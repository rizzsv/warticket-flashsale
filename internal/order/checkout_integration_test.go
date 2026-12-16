//go:build integration

package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var orderStack *testutil.Stack

// integrationWebhookSecret signs webhooks in the integration suite.
const integrationWebhookSecret = "order-integration-webhook-hmac-0123456789"

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	stack, err := testutil.StartStack(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start order testcontainers stack: %v\n", err)
		os.Exit(1)
	}
	orderStack = stack

	code := m.Run()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := orderStack.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close order testcontainers stack: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

// fakeGateway is an in-test payment gateway. On every intent it inspects PostgreSQL from a separate
// connection: the order must already be committed and its row must not be locked. That proves no
// outbound HTTP happens inside the checkout transaction.
type fakeGateway struct {
	srv  *httptest.Server
	pool interface {
		Begin(ctx context.Context) (pgx.Tx, error)
	}

	calls           atomic.Int32
	uncommitted     atomic.Int32
	lockedDuringRPC atomic.Int32
	failNext        atomic.Int32 // answer 503 without creating an intent
	hangNext        atomic.Int32 // create the intent, then stall past the client timeout (unknown outcome)
	hangFor         time.Duration
	delay           time.Duration // added to every successful answer
	// onIntent runs after the intent exists and before the gateway answers; used to deliver a webhook that
	// beats checkout to storing payment_ref (conflict C5).
	onIntent func(orderID, paymentRef string)

	mu       sync.Mutex
	intents  map[string]string   // order_id -> payment_ref, idempotent per order like a real gateway
	idemKeys map[string][]string // order_id -> Idempotency-Key header of every call
}

func newFakeGateway(t *testing.T) *fakeGateway {
	t.Helper()
	gw := &fakeGateway{pool: orderStack.Postgres.Pool, intents: map[string]string{}, idemKeys: map[string][]string{}}
	gw.srv = httptest.NewServer(http.HandlerFunc(gw.serve))
	t.Cleanup(gw.srv.Close)
	return gw
}

func (g *fakeGateway) serve(w http.ResponseWriter, r *http.Request) {
	g.calls.Add(1)
	var body struct {
		OrderID string `json:"order_id"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	g.inspect(r.Context(), body.OrderID)

	g.mu.Lock()
	g.idemKeys[body.OrderID] = append(g.idemKeys[body.OrderID], r.Header.Get("Idempotency-Key"))
	g.mu.Unlock()

	if g.failNext.Load() > 0 {
		g.failNext.Add(-1)
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}

	g.mu.Lock()
	ref, ok := g.intents[body.OrderID]
	if !ok {
		ref = "pay_" + body.OrderID
		g.intents[body.OrderID] = ref
	}
	g.mu.Unlock()

	if g.onIntent != nil {
		g.onIntent(body.OrderID, ref)
	}
	if g.hangNext.Load() > 0 {
		g.hangNext.Add(-1)
		time.Sleep(g.hangFor) // the intent exists, but the client gives up first
	}
	time.Sleep(g.delay)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	if err := json.NewEncoder(w).Encode(map[string]string{"payment_ref": ref, "order_id": body.OrderID}); err != nil {
		g.lockedDuringRPC.Add(1) // surfaces as a test failure in assertNoRPCInsideTx
	}
}

func (g *fakeGateway) inspect(ctx context.Context, orderID string) {
	tx, err := g.pool.Begin(ctx)
	if err != nil {
		g.lockedDuringRPC.Add(1)
		return
	}
	defer rollbackQuietly(context.WithoutCancel(ctx), tx)

	// Visibility from another READ COMMITTED connection proves the creating transaction committed (and so
	// released its locks). Only the order row is probed: concurrent *losing* checkouts legitimately hold the
	// reservation row lock for a moment, but no other transaction ever locks the new order row.
	var id uuid.UUID
	err = tx.QueryRow(ctx, `SELECT id FROM orders WHERE id = $1 FOR UPDATE NOWAIT`, orderID).Scan(&id)
	var pgErr *pgconn.PgError
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		g.uncommitted.Add(1)
	case errors.As(err, &pgErr) && pgErr.Code == "55P03": // lock_not_available
		g.lockedDuringRPC.Add(1)
	case err != nil:
		g.lockedDuringRPC.Add(1)
	}
}

// rollbackQuietly ends a probe transaction; ErrTxClosed after commit is expected and ignored.
func rollbackQuietly(ctx context.Context, tx pgx.Tx) {
	if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
		fmt.Fprintf(os.Stderr, "rollback probe tx: %v\n", err)
	}
}

type checkoutIntegrationEnv struct {
	t        *testing.T
	ctx      context.Context
	gw       *fakeGateway
	api      *httptest.Server
	tokens   *auth.TokenManager
	svc      *CheckoutService
	repo     *PostgresRepository
	stock    *stock.RedisStore
	resvSvc  *reservation.Service
	eventID  uuid.UUID
	catID    uuid.UUID
	quota    int32
	priceIDR int64
	signer   *webhooksig.Signer
}

// envOptions tunes the stack for failure-path tests. Zero values mean the production-like defaults.
type envOptions struct {
	lockTimeout    time.Duration               // IDEMPOTENCY_LOCK_TIMEOUT (default 1m)
	paymentTimeout time.Duration               // PAYMENT_TIMEOUT (default 2s)
	wrap           func(Checkouter) Checkouter // e.g. inject a process crash around the service
}

func newCheckoutIntegrationEnv(t *testing.T, quota int32) *checkoutIntegrationEnv {
	t.Helper()
	return newCheckoutIntegrationEnvWith(t, quota, envOptions{})
}

func newCheckoutIntegrationEnvWith(t *testing.T, quota int32, opts envOptions) *checkoutIntegrationEnv {
	t.Helper()
	if opts.lockTimeout <= 0 {
		opts.lockTimeout = time.Minute
	}
	if opts.paymentTimeout <= 0 {
		opts.paymentTimeout = 2 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	if err := orderStack.Reset(ctx); err != nil {
		t.Fatalf("reset stack: %v", err)
	}
	pool := orderStack.Postgres.Pool
	rdb := orderStack.Redis.Client
	log := discardLogger()

	env := &checkoutIntegrationEnv{t: t, ctx: ctx, quota: quota, priceIDR: 750_000}
	env.gw = newFakeGateway(t)

	catalogRepo := catalog.NewPostgresRepository(pool)
	now := time.Now().UTC()
	env.eventID, env.catID = uuid.New(), uuid.New()
	if _, err := catalogRepo.CreateEvent(ctx, catalog.CreateEventInput{
		ID: env.eventID, Name: "Checkout " + env.eventID.String(), Venue: "GBK",
		StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now.Add(-time.Hour), SaleEndsAt: now.Add(24 * time.Hour),
		Status: "PUBLISHED",
	}); err != nil {
		t.Fatalf("create event: %v", err)
	}
	if _, err := catalogRepo.CreateTicketCategory(ctx, catalog.CreateCategoryInput{
		ID: env.catID, EventID: env.eventID, Name: "CAT 1", PriceIDR: env.priceIDR, Quota: quota,
	}); err != nil {
		t.Fatalf("create category: %v", err)
	}

	env.stock = stock.NewRedisStore(rdb)
	if _, err := env.stock.WarmUp(ctx, env.catID, quota); err != nil {
		t.Fatalf("warm up: %v", err)
	}
	env.resvSvc = reservation.NewService(reservation.NewPostgresRepository(pool), catalogRepo, env.stock,
		reservation.NewRedisLocker(rdb), 10*time.Minute, log)

	tokens, err := auth.NewTokenManager("checkout-integration-secret-32chars", "warticket-api", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	env.tokens = tokens

	payClient, err := payment.NewHTTPClient(env.gw.srv.URL, opts.paymentTimeout)
	if err != nil {
		t.Fatal(err)
	}
	env.repo = NewPostgresRepository(pool)
	env.svc = NewCheckoutService(env.repo, pool, payClient, CheckoutConfig{
		PaymentTTL: 15 * time.Minute, CallbackURL: "http://api.test/v1/webhooks/payment",
	}, log)

	env.signer, err = webhooksig.NewSigner(integrationWebhookSecret, webhooksig.DefaultTolerance)
	if err != nil {
		t.Fatal(err)
	}

	idemStore, err := idempotency.NewPostgresStore(pool, 24*time.Hour, opts.lockTimeout)
	if err != nil {
		t.Fatal(err)
	}
	idem := idempotency.New(idemStore, func(r *http.Request) (uuid.UUID, bool) {
		id, ok := auth.UserFromContext(r.Context())
		return id.UserID, ok
	}, log)
	router := httpserver.NewRouter(config.Config{AppEnv: "prod"}, log, nil, func(r chi.Router) {
		var svc Checkouter = env.svc
		if opts.wrap != nil {
			svc = opts.wrap(env.svc)
		}
		NewHandler(svc, log).RegisterRoutes(r, auth.RequireAuth(tokens, log), idem.Handler)
		webhookSvc := NewPaymentWebhookService(NewPaymentRepository(pool), pool, env.stock, log)
		NewWebhookHandler(webhookSvc, env.signer, log).RegisterRoutes(r)
	})
	env.api = httptest.NewServer(router)
	t.Cleanup(env.api.Close)
	return env
}

func (e *checkoutIntegrationEnv) newUser() (uuid.UUID, string) {
	e.t.Helper()
	id := uuid.New()
	if _, err := orderStack.Postgres.Pool.Exec(e.ctx,
		`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'x', 'user')`,
		id, id.String()+"@checkout.test"); err != nil {
		e.t.Fatalf("insert user: %v", err)
	}
	token, _, err := e.tokens.Issue(id, auth.RoleUser)
	if err != nil {
		e.t.Fatalf("issue token: %v", err)
	}
	return id, token
}

func (e *checkoutIntegrationEnv) reserve(userID uuid.UUID, qty int32) uuid.UUID {
	e.t.Helper()
	d, err := e.resvSvc.Reserve(e.ctx, userID, e.catID, qty)
	if err != nil {
		e.t.Fatalf("reserve: %v", err)
	}
	return d.ID
}

type apiResponse struct {
	status int
	body   []byte
	header http.Header
}

func (e *checkoutIntegrationEnv) checkout(token, key string, resvID uuid.UUID) apiResponse {
	e.t.Helper()
	payload, err := json.Marshal(map[string]string{"reservation_id": resvID.String()})
	if err != nil {
		e.t.Errorf("encode checkout body: %v", err)
		return apiResponse{}
	}
	// Called from multiple goroutines: report with Errorf, never Fatalf.
	req, err := http.NewRequestWithContext(e.ctx, http.MethodPost, e.api.URL+"/v1/checkout", bytes.NewReader(payload))
	if err != nil {
		e.t.Errorf("build checkout request: %v", err)
		return apiResponse{}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	if key != "" {
		req.Header.Set(idempotency.HeaderKey, key)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Errorf("checkout request: %v", err)
		return apiResponse{}
	}
	var buf bytes.Buffer
	_, readErr := buf.ReadFrom(resp.Body)
	if closeErr := resp.Body.Close(); readErr == nil {
		readErr = closeErr
	}
	if readErr != nil {
		e.t.Errorf("read checkout response: %v", readErr)
	}
	return apiResponse{status: resp.StatusCode, body: buf.Bytes(), header: resp.Header}
}

func (e *checkoutIntegrationEnv) count(query string, args ...any) int {
	e.t.Helper()
	var n int
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx, query, args...).Scan(&n); err != nil {
		e.t.Fatalf("count %q: %v", query, err)
	}
	return n
}

func (e *checkoutIntegrationEnv) reservationStatus(id uuid.UUID) string {
	e.t.Helper()
	var s string
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx, `SELECT status FROM reservations WHERE id = $1`, id).Scan(&s); err != nil {
		e.t.Fatalf("read reservation: %v", err)
	}
	return s
}

func (e *checkoutIntegrationEnv) remaining() int32 {
	e.t.Helper()
	rem, ok, err := e.stock.GetRemaining(e.ctx, e.catID)
	if err != nil || !ok {
		e.t.Fatalf("read redis stock: ok=%v err=%v", ok, err)
	}
	return rem
}

func (e *checkoutIntegrationEnv) assertNoRPCInsideTx() {
	e.t.Helper()
	if n := e.gw.uncommitted.Load(); n != 0 {
		e.t.Fatalf("gateway saw %d uncommitted order(s): intent requested before commit", n)
	}
	if n := e.gw.lockedDuringRPC.Load(); n != 0 {
		e.t.Fatalf("gateway found the order row locked %d time(s): HTTP call inside the DB transaction", n)
	}
}

func TestIntegrationCheckoutValidReservationBecomesPendingOrder(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 3)

	resp := env.checkout(token, uuid.NewString(), resvID)
	if resp.status != http.StatusCreated {
		t.Fatalf("status = %d body=%s", resp.status, resp.body)
	}
	var got CheckoutResult
	if err := json.Unmarshal(resp.body, &got); err != nil {
		t.Fatal(err)
	}
	if got.Status != StatusPendingPayment || got.Amount != 3*env.priceIDR || got.PaymentRef == nil ||
		*got.PaymentRef != "pay_"+got.OrderID.String() {
		t.Fatalf("unexpected response: %s", resp.body)
	}
	if d := time.Until(got.PayBefore); d < 14*time.Minute || d > 16*time.Minute {
		t.Fatalf("pay_before should be ~15m ahead, got %s", d)
	}

	ord, err := env.repo.GetOrderByID(env.ctx, got.OrderID)
	if err != nil {
		t.Fatal(err)
	}
	if ord.Status != StatusPendingPayment || ord.ReservationID != resvID || ord.UserID != userID ||
		ord.PaymentRef == nil || ord.TotalIDR != 3*env.priceIDR {
		t.Fatalf("persisted order mismatch: %+v", ord)
	}
	if s := env.reservationStatus(resvID); s != "CONVERTED" {
		t.Fatalf("reservation status = %s, want CONVERTED", s)
	}
	if n := env.count(`SELECT count(*) FROM order_items WHERE order_id = $1 AND qty = 3 AND unit_price_idr = $2`,
		got.OrderID, env.priceIDR); n != 1 {
		t.Fatalf("order items = %d, want 1", n)
	}
	// Checkout keeps the stock held: Redis is unchanged and nothing is sold yet.
	if rem := env.remaining(); rem != env.quota-3 {
		t.Fatalf("redis remaining = %d, want %d", rem, env.quota-3)
	}
	if n := env.count(`SELECT sold FROM ticket_categories WHERE id = $1`, env.catID); n != 0 {
		t.Fatalf("sold = %d, want 0 until payment", n)
	}
	env.assertNoRPCInsideTx()
}

func TestIntegrationCheckoutExpiredReservationIs410AndCreatesNoOrder(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 2)
	// Deadline passed, sweeper has not run yet: still HELD in the database.
	if _, err := orderStack.Postgres.Pool.Exec(env.ctx,
		`UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1`, resvID); err != nil {
		t.Fatal(err)
	}

	resp := env.checkout(token, uuid.NewString(), resvID)
	if resp.status != http.StatusGone || !bytes.Contains(resp.body, []byte("RESERVATION_EXPIRED")) {
		t.Fatalf("status = %d body=%s, want 410 RESERVATION_EXPIRED", resp.status, resp.body)
	}
	if n := env.count(`SELECT count(*) FROM orders`); n != 0 {
		t.Fatalf("orders = %d, want 0", n)
	}
	if n := env.count(`SELECT count(*) FROM order_items`); n != 0 {
		t.Fatalf("order_items = %d, want 0", n)
	}
	if env.gw.calls.Load() != 0 {
		t.Fatal("gateway must not be called")
	}
}

func TestIntegrationCheckoutForeignReservationIs404LikeMissingOne(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	ownerID, _ := env.newUser()
	_, attackerToken := env.newUser()
	resvID := env.reserve(ownerID, 1)

	foreign := env.checkout(attackerToken, uuid.NewString(), resvID)
	missing := env.checkout(attackerToken, uuid.NewString(), uuid.New())

	if foreign.status != http.StatusNotFound || missing.status != http.StatusNotFound {
		t.Fatalf("statuses foreign=%d missing=%d, want 404/404", foreign.status, missing.status)
	}
	if !bytes.Equal(foreign.body, missing.body) {
		t.Fatalf("404 bodies must be identical (no existence leak):\n%s\n%s", foreign.body, missing.body)
	}
	if s := env.reservationStatus(resvID); s != "HELD" {
		t.Fatalf("owner's reservation must stay HELD, got %s", s)
	}
	if n := env.count(`SELECT count(*) FROM orders`); n != 0 {
		t.Fatalf("orders = %d, want 0", n)
	}
}

func TestIntegrationCheckoutTwiceWithDifferentKeysSecondIs409(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 1)

	first := env.checkout(token, uuid.NewString(), resvID)
	second := env.checkout(token, uuid.NewString(), resvID)

	if first.status != http.StatusCreated {
		t.Fatalf("first status = %d body=%s", first.status, first.body)
	}
	if second.status != http.StatusConflict || !bytes.Contains(second.body, []byte("ORDER_ALREADY_EXISTS")) {
		t.Fatalf("second status = %d body=%s, want 409 ORDER_ALREADY_EXISTS", second.status, second.body)
	}
	if n := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resvID); n != 1 {
		t.Fatalf("orders = %d, want 1", n)
	}
}

func TestIntegrationCheckoutParallelDifferentKeysCreateOneOrder(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 2)

	const n = 12
	var created, conflicts, other atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(n)
	for range n {
		go func() {
			defer wg.Done()
			<-start
			switch resp := env.checkout(token, uuid.NewString(), resvID); resp.status {
			case http.StatusCreated:
				created.Add(1)
			case http.StatusConflict:
				conflicts.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if created.Load() != 1 || conflicts.Load() != n-1 || other.Load() != 0 {
		t.Fatalf("created=%d conflicts=%d other=%d, want 1/%d/0", created.Load(), conflicts.Load(), other.Load(), n-1)
	}
	if c := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resvID); c != 1 {
		t.Fatalf("orders = %d, want 1", c)
	}
	if env.gw.calls.Load() != 1 {
		t.Fatalf("gateway calls = %d, want 1", env.gw.calls.Load())
	}
	env.assertNoRPCInsideTx()
}

func TestIntegrationCheckoutSameKeyIsReplayedNotRepeated(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 1)
	key := uuid.NewString()

	first := env.checkout(token, key, resvID)
	again := env.checkout(token, key, resvID)

	if first.status != http.StatusCreated || again.status != http.StatusCreated {
		t.Fatalf("statuses %d/%d, want 201/201", first.status, again.status)
	}
	if !bytes.Equal(first.body, again.body) || again.header.Get(idempotency.HeaderReplayed) != "true" {
		t.Fatalf("second response must be a byte-identical replay: %s vs %s", first.body, again.body)
	}
	if env.gw.calls.Load() != 1 {
		t.Fatalf("gateway calls = %d, want 1", env.gw.calls.Load())
	}
}

func TestIntegrationCheckoutGatewayDownThenSameKeyResumes(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 2)
	key := uuid.NewString()
	env.gw.failNext.Store(1)

	failed := env.checkout(token, key, resvID)
	if failed.status != http.StatusBadGateway || failed.header.Get("Retry-After") == "" {
		t.Fatalf("status = %d body=%s, want 502 with Retry-After", failed.status, failed.body)
	}
	if n := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1 AND status = 'PENDING_PAYMENT' AND payment_ref IS NULL`, resvID); n != 1 {
		t.Fatalf("order must be committed without payment_ref, found %d", n)
	}

	if other := env.checkout(token, uuid.NewString(), resvID); other.status != http.StatusConflict {
		t.Fatalf("different key status = %d, want 409", other.status)
	}

	resumed := env.checkout(token, key, resvID)
	if resumed.status != http.StatusCreated {
		t.Fatalf("resume status = %d body=%s", resumed.status, resumed.body)
	}
	var got CheckoutResult
	if err := json.Unmarshal(resumed.body, &got); err != nil {
		t.Fatal(err)
	}
	if got.PaymentRef == nil {
		t.Fatal("resumed checkout must carry payment_ref")
	}
	if n := env.count(`SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d, want 1", n)
	}
	if rem := env.remaining(); rem != env.quota-2 {
		t.Fatalf("redis remaining = %d, want %d (stock held once)", rem, env.quota-2)
	}
	env.assertNoRPCInsideTx()
}

// TestIntegrationCheckoutVsSweeperRaceExactlyOneWins races checkout against the W1-08 reservation sweeper on
// reservations at their deadline. The checkout clock sits 1ms before expires_at and the reservation row is
// already past it for the sweeper, so both are entitled to act and the row lock decides. Exactly one must win
// per reservation, and stock must stay consistent.
func TestIntegrationCheckoutVsSweeperRaceExactlyOneWins(t *testing.T) {
	const rounds = 30
	env := newCheckoutIntegrationEnv(t, rounds)
	pool := orderStack.Postgres.Pool
	catalogRepo := catalog.NewPostgresRepository(pool)

	var checkoutWins, sweeperWins int
	var convertedQty int32
	for i := range rounds {
		userID, _ := env.newUser()
		resvID := env.reserve(userID, 1)
		var expiresAt time.Time
		if err := pool.QueryRow(env.ctx,
			`UPDATE reservations SET expires_at = now() - interval '5 milliseconds' WHERE id = $1 RETURNING expires_at`,
			resvID).Scan(&expiresAt); err != nil {
			t.Fatal(err)
		}
		env.svc.nowFn = func() time.Time { return expiresAt.Add(-time.Millisecond) }

		sweeper := reservation.NewSweeper(reservation.NewPostgresRepository(pool), pool, catalogRepo, env.stock,
			reservation.NewRedisLocker(orderStack.Redis.Client), time.Hour, 100, discardLogger())

		var wg sync.WaitGroup
		var checkoutErr, sweepErr error
		var sweepRes reservation.SweepResult
		start := make(chan struct{})
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			_, checkoutErr = env.svc.Checkout(env.ctx, userID, resvID, uuid.NewString())
		}()
		go func() {
			defer wg.Done()
			<-start
			sweepRes, sweepErr = sweeper.SweepOnce(env.ctx)
		}()
		close(start)
		wg.Wait()

		if sweepErr != nil {
			t.Fatalf("round %d: sweeper error: %v", i, sweepErr)
		}
		status := env.reservationStatus(resvID)
		orders := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resvID)

		switch {
		case checkoutErr == nil:
			if status != "CONVERTED" || orders != 1 || sweepRes.ExpiredCount != 0 {
				t.Fatalf("round %d: checkout won but status=%s orders=%d swept=%d", i, status, orders, sweepRes.ExpiredCount)
			}
			checkoutWins++
			convertedQty++
		case errors.Is(checkoutErr, ErrReservationExpired):
			if status != "EXPIRED" || orders != 0 || sweepRes.ExpiredCount != 1 || sweepRes.ReleasedCount != 1 {
				t.Fatalf("round %d: sweeper won but status=%s orders=%d result=%+v", i, status, orders, sweepRes)
			}
			sweeperWins++
		default:
			t.Fatalf("round %d: unexpected checkout error: %v", i, checkoutErr)
		}
	}

	if want := env.quota - convertedQty; env.remaining() != want {
		t.Fatalf("redis remaining = %d, want quota - converted = %d", env.remaining(), want)
	}
	t.Logf("checkout won %d, sweeper won %d of %d rounds", checkoutWins, sweeperWins, rounds)
	env.assertNoRPCInsideTx()
}

func TestIntegrationCheckoutRaceDeterministicOrderings(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	pool := orderStack.Postgres.Pool
	catalogRepo := catalog.NewPostgresRepository(pool)
	newSweeper := func() *reservation.Sweeper {
		return reservation.NewSweeper(reservation.NewPostgresRepository(pool), pool, catalogRepo, env.stock,
			reservation.NewRedisLocker(orderStack.Redis.Client), time.Hour, 100, discardLogger())
	}
	expire := func(id uuid.UUID) time.Time {
		var at time.Time
		if err := pool.QueryRow(env.ctx,
			`UPDATE reservations SET expires_at = now() - interval '5 milliseconds' WHERE id = $1 RETURNING expires_at`,
			id).Scan(&at); err != nil {
			t.Fatal(err)
		}
		return at
	}

	t.Run("sweeper first then checkout is 410", func(t *testing.T) {
		userID, _ := env.newUser()
		resvID := env.reserve(userID, 1)
		at := expire(resvID)
		if res, err := newSweeper().SweepOnce(env.ctx); err != nil || res.ExpiredCount != 1 {
			t.Fatalf("sweep: %+v %v", res, err)
		}
		env.svc.nowFn = func() time.Time { return at.Add(-time.Millisecond) }
		if _, err := env.svc.Checkout(env.ctx, userID, resvID, uuid.NewString()); !errors.Is(err, ErrReservationExpired) {
			t.Fatalf("err = %v, want ErrReservationExpired", err)
		}
	})

	t.Run("checkout first then sweeper skips converted row", func(t *testing.T) {
		userID, _ := env.newUser()
		resvID := env.reserve(userID, 1)
		at := expire(resvID)
		env.svc.nowFn = func() time.Time { return at.Add(-time.Millisecond) }
		if _, err := env.svc.Checkout(env.ctx, userID, resvID, uuid.NewString()); err != nil {
			t.Fatalf("checkout: %v", err)
		}
		if res, err := newSweeper().SweepOnce(env.ctx); err != nil || res.ExpiredCount != 0 {
			t.Fatalf("sweeper must ignore the converted reservation: %+v %v", res, err)
		}
	})

	t.Run("sweeper skips a reservation locked by an in-flight checkout", func(t *testing.T) {
		userID, _ := env.newUser()
		resvID := env.reserve(userID, 1)
		expire(resvID)
		tx, err := pool.Begin(env.ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer rollbackQuietly(context.Background(), tx)
		if _, err := NewPostgresRepository(pool).WithTx(tx).LockReservationForCheckout(env.ctx, resvID, userID); err != nil {
			t.Fatal(err)
		}
		if res, err := newSweeper().SweepOnce(env.ctx); err != nil || res.ExpiredCount != 0 {
			t.Fatalf("SKIP LOCKED must skip the locked row: %+v %v", res, err)
		}
	})
}

func TestIntegrationExpirySweeperExpiresUnpaidOrderAndReturnsStockOnce(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 4)
	resp := env.checkout(token, uuid.NewString(), resvID)
	if resp.status != http.StatusCreated {
		t.Fatalf("checkout status = %d body=%s", resp.status, resp.body)
	}
	if rem := env.remaining(); rem != 6 {
		t.Fatalf("remaining after checkout = %d, want 6", rem)
	}
	if _, err := orderStack.Postgres.Pool.Exec(env.ctx,
		`UPDATE orders SET pay_before = now() - interval '1 second' WHERE reservation_id = $1`, resvID); err != nil {
		t.Fatal(err)
	}

	pool := orderStack.Postgres.Pool
	// Two workers sweep in parallel: SKIP LOCKED + release_once marker must return the stock exactly once.
	var wg sync.WaitGroup
	results := make([]ExpirySweepResult, 2)
	wg.Add(2)
	for i := range 2 {
		go func() {
			defer wg.Done()
			sw := NewExpirySweeper(NewPostgresRepository(pool), pool, env.stock, time.Hour, 10, discardLogger())
			res, err := sw.SweepOnce(env.ctx)
			if err != nil {
				t.Errorf("sweep %d: %v", i, err)
			}
			results[i] = res
		}()
	}
	wg.Wait()

	if total := results[0].ExpiredCount + results[1].ExpiredCount; total != 1 {
		t.Fatalf("expired count across sweepers = %d, want 1", total)
	}
	if n := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1 AND status = 'EXPIRED'`, resvID); n != 1 {
		t.Fatal("order must be EXPIRED")
	}
	if rem := env.remaining(); rem != 10 {
		t.Fatalf("remaining after expiry = %d, want 10 (stock returned exactly once)", rem)
	}

	// Another cycle and a resumed checkout must not touch the expired order or the stock again.
	sw := NewExpirySweeper(NewPostgresRepository(pool), pool, env.stock, time.Hour, 10, discardLogger())
	if res, err := sw.SweepOnce(env.ctx); err != nil || res.ExpiredCount != 0 {
		t.Fatalf("re-sweep: %+v %v", res, err)
	}
	if rem := env.remaining(); rem != 10 {
		t.Fatalf("remaining = %d after re-sweep, want 10", rem)
	}
}
