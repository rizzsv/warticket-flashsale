//go:build integration

package integration_test

// Stock reconciliation (W3-05) against real PostgreSQL and Redis.

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/reconcile"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

type reconEnv struct {
	t       *testing.T
	ctx     context.Context
	stock   *stock.RedisStore
	svc     *reconcile.Service
	resv    *reservation.Service
	eventID uuid.UUID
	catID   uuid.UUID
	quota   int32
	price   int64
}

func newReconEnv(t *testing.T, quota int32) *reconEnv {
	t.Helper()
	ctx := resetStack(t)
	pool := testStack.Postgres.Pool
	e := &reconEnv{t: t, ctx: ctx, eventID: uuid.New(), catID: uuid.New(), quota: quota, price: 100_000}
	if _, err := pool.Exec(ctx, `INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		VALUES ($1, 'Recon', 'V', now() + interval '2 days', now() - interval '1 hour', now() + interval '1 day', 'PUBLISHED')`, e.eventID); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO ticket_categories (id, event_id, name, price_idr, quota) VALUES ($1, $2, 'C', $3, $4)`,
		e.catID, e.eventID, e.price, quota); err != nil {
		t.Fatal(err)
	}
	e.stock = stock.NewRedisStore(testStack.Redis.Client)
	if _, err := e.stock.WarmUp(ctx, e.catID, quota); err != nil {
		t.Fatal(err)
	}
	locker := reservation.NewRedisLocker(testStack.Redis.Client)
	e.svc = reconcile.NewService(reconcile.NewPostgresRepository(pool), pool, e.stock, locker, discardLogger())
	e.resv = reservation.NewService(reservation.NewPostgresRepository(pool), catalog.NewPostgresRepository(pool), e.stock,
		locker, 10*time.Minute, discardLogger(), reservation.WithExpectedStock(e.svc.ExpectedAvailable))
	return e
}

func (e *reconEnv) newUser() uuid.UUID {
	e.t.Helper()
	id := uuid.New()
	if _, err := testStack.Postgres.Pool.Exec(e.ctx, `INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'x', 'user')`,
		id, id.String()+"@recon.test"); err != nil {
		e.t.Fatal(err)
	}
	return id
}

// reserve goes through the real reservation service (Redis decrement + HELD row).
func (e *reconEnv) reserve(qty int32) uuid.UUID {
	e.t.Helper()
	d, err := e.resv.Reserve(e.ctx, e.newUser(), e.catID, qty)
	if err != nil {
		e.t.Fatalf("reserve: %v", err)
	}
	return d.ID
}

// settle moves a HELD reservation into an order with the given status the way checkout and the payment webhook
// do: none of these transitions touches Redis, PAID adds to sold in the same transaction.
func (e *reconEnv) settle(resvID uuid.UUID, status string) {
	e.t.Helper()
	tx, err := testStack.Postgres.Pool.Begin(e.ctx)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() {
		if rbErr := tx.Rollback(e.ctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			e.t.Logf("rollback: %v", rbErr)
		}
	}()
	var userID uuid.UUID
	var qty int32
	if err := tx.QueryRow(e.ctx, `UPDATE reservations SET status = 'CONVERTED', updated_at = now() WHERE id = $1 RETURNING user_id, qty`,
		resvID).Scan(&userID, &qty); err != nil {
		e.t.Fatal(err)
	}
	if _, err := tx.Exec(e.ctx, `INSERT INTO orders (id, user_id, reservation_id, total_idr, status, pay_before)
		VALUES ($1, $2, $3, $4, $5, now() + interval '15 minutes')`, uuid.New(), userID, resvID, int64(qty)*e.price, status); err != nil {
		e.t.Fatal(err)
	}
	if status == "PAID" {
		if _, err := tx.Exec(e.ctx, `UPDATE ticket_categories SET sold = sold + $2 WHERE id = $1`, e.catID, qty); err != nil {
			e.t.Fatal(err)
		}
	}
	if err := tx.Commit(e.ctx); err != nil {
		e.t.Fatal(err)
	}
}

func (e *reconEnv) redis() (int32, bool) {
	e.t.Helper()
	v, ok, err := e.stock.GetRemaining(e.ctx, e.catID)
	if err != nil {
		e.t.Fatal(err)
	}
	return v, ok
}

func (e *reconEnv) setRedis(v int32) {
	e.t.Helper()
	if err := testStack.Redis.Client.Set(e.ctx, stock.Key(e.catID), v, 0).Err(); err != nil {
		e.t.Fatal(err)
	}
}

func (e *reconEnv) expected() reconcile.Expected {
	e.t.Helper()
	exp, err := e.svc.ComputeExpectedStock(e.ctx, e.catID)
	if err != nil {
		e.t.Fatal(err)
	}
	return exp
}

func (e *reconEnv) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := testStack.Postgres.Pool.QueryRow(e.ctx, q, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
	return n
}

func (e *reconEnv) sum32(q string, args ...any) int32 {
	e.t.Helper()
	var n int32
	if err := testStack.Postgres.Pool.QueryRow(e.ctx, q, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
	return n
}

// makeQuiet ages every change of the category, as if the sale had been idle for an hour.
func (e *reconEnv) makeQuiet() {
	e.t.Helper()
	for _, q := range []string{
		`UPDATE reservations SET updated_at = now() - interval '1 hour' WHERE category_id = $1`,
		`UPDATE orders o SET updated_at = now() - interval '1 hour' FROM reservations r WHERE r.id = o.reservation_id AND r.category_id = $1`,
	} {
		if _, err := testStack.Postgres.Pool.Exec(e.ctx, q, e.catID); err != nil {
			e.t.Fatal(err)
		}
	}
}

// The formula counts every HELD reservation (also one past expires_at, C7) and every PENDING_PAYMENT order, and
// nothing that has been released, expired, failed or sold.
func TestIntegrationReconcileComputeExpectedStock(t *testing.T) {
	e := newReconEnv(t, 30)
	e.reserve(2)            // HELD
	overdue := e.reserve(1) // HELD past expires_at, not swept yet
	e.settle(e.reserve(3), "PENDING_PAYMENT")
	e.settle(e.reserve(4), "PAID")    // sold
	e.settle(e.reserve(2), "FAILED")  // stock already returned
	e.settle(e.reserve(1), "EXPIRED") // stock already returned
	if _, err := testStack.Postgres.Pool.Exec(e.ctx, `UPDATE reservations SET expires_at = now() - interval '1 minute' WHERE id = $1`, overdue); err != nil {
		t.Fatal(err)
	}
	got := e.expected()
	want := reconcile.Expected{Quota: 30, Sold: 4, Held: 3, PendingPayment: 3}
	if got != want || got.Available() != 20 {
		t.Fatalf("expected %+v (available %d), want %+v (20)", got, got.Available(), want)
	}
	if _, err := e.svc.ComputeExpectedStock(e.ctx, uuid.New()); !errors.Is(err, reconcile.ErrCategoryNotFound) {
		t.Fatalf("unknown category: %v", err)
	}
}

// AC1: a deleted stock key is back at the right value within one reconciliation interval.
func TestIntegrationReconcileRestoresDeletedKeyWithinInterval(t *testing.T) {
	e := newReconEnv(t, 20)
	e.reserve(3)
	e.settle(e.reserve(2), "PENDING_PAYMENT")
	e.settle(e.reserve(4), "PAID")
	want := e.expected().Available() // 20 − 4 − 3 − 2 = 11; quota − sold would wrongly give 16
	if got, _ := e.redis(); want != 11 || got != 11 {
		t.Fatalf("precondition: redis %d, expected %d", got, want)
	}

	if err := testStack.Redis.Client.Del(e.ctx, stock.Key(e.catID)).Err(); err != nil {
		t.Fatal(err)
	}
	const interval = 200 * time.Millisecond
	ctx, cancel := context.WithCancel(e.ctx)
	done := make(chan struct{})
	go func() {
		e.svc.Run(ctx, interval, reconcile.ModeReport)
		close(done)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitRestored := func(label string) time.Duration {
		start := time.Now()
		for time.Since(start) < 10*interval {
			if v, ok := e.redis(); ok {
				if v != want {
					t.Fatalf("%s: restored to %d, want %d", label, v, want)
				}
				return time.Since(start)
			}
			time.Sleep(10 * time.Millisecond) // polling Redis state, not synchronising goroutines
		}
		t.Fatalf("%s: key not restored within %s", label, 10*interval)
		return 0
	}
	waitRestored("startup run")

	// Deleted again while the job is running: the next tick restores it.
	if err := testStack.Redis.Client.Del(e.ctx, stock.Key(e.catID)).Err(); err != nil {
		t.Fatal(err)
	}
	if took := waitRestored("periodic run"); took > 2*interval {
		t.Fatalf("restored after %s, want within one interval (%s)", took, interval)
	}
	if n := e.count(`SELECT count(*) FROM stock_discrepancies WHERE category_id = $1 AND action = 'WARMED_UP'
		AND source = 'worker' AND actual IS NULL AND applied = 11 AND expected = 11`, e.catID); n < 2 {
		t.Fatalf("warm-ups recorded: %d, want 2", n)
	}
}

// C8: the reservation service's lazy warm-up uses the same formula.
func TestIntegrationLazyWarmUpUsesExpectedStock(t *testing.T) {
	e := newReconEnv(t, 10)
	e.reserve(3)
	e.settle(e.reserve(2), "PENDING_PAYMENT")
	if err := testStack.Redis.Client.Del(e.ctx, stock.Key(e.catID)).Err(); err != nil {
		t.Fatal(err)
	}
	e.reserve(1) // finds the key missing and warms it up first
	if got, _ := e.redis(); got != 10-3-2-1 {
		t.Fatalf("redis %d, want %d (quota − sold would give %d)", got, 10-3-2-1, 10-1)
	}
	if res, err := e.svc.Reconcile(e.ctx, e.catID, reconcile.ModeReport, reconcile.SourceWorker); err != nil || res.Action != reconcile.ActionInSync {
		t.Fatalf("%+v %v", res, err)
	}
}

type adminClient struct {
	t   *testing.T
	srv *httptest.Server
}

func newAdminServer(t *testing.T, svc *reconcile.Service) (*adminClient, *auth.TokenManager) {
	t.Helper()
	tokens, err := auth.NewTokenManager("integration-reconcile-jwt-secret-0123456789", "warticket-test", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	log := discardLogger()
	r := chi.NewRouter()
	reconcile.NewHandler(svc, log).RegisterRoutes(r, auth.RequireAuth(tokens, log), auth.RequireRole(auth.RoleAdmin, log))
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return &adminClient{t: t, srv: srv}, tokens
}

type reconcileReply struct {
	code int
	res  reconcile.Result
	raw  string
}

func (c *adminClient) post(token string, catID uuid.UUID, query string) reconcileReply {
	req, err := http.NewRequest(http.MethodPost, c.srv.URL+"/v1/admin/categories/"+catID.String()+"/reconcile"+query, nil)
	if err != nil {
		c.t.Errorf("build request: %v", err)
		return reconcileReply{}
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Errorf("request: %v", err)
		return reconcileReply{}
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			c.t.Errorf("close body: %v", cerr)
		}
	}()
	var raw json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&raw); err != nil {
		c.t.Errorf("decode: %v", err)
	}
	out := reconcileReply{code: resp.StatusCode, raw: string(raw)}
	if resp.StatusCode == http.StatusOK {
		if err := json.Unmarshal(raw, &out.res); err != nil {
			c.t.Errorf("decode result: %v", err)
		}
	}
	return out
}

// AC2: a wrong value is logged and recorded by the job, and the admin endpoint corrects it.
func TestIntegrationReconcileReportsDriftAndAdminFixesIt(t *testing.T) {
	e := newReconEnv(t, 50)
	e.reserve(4)
	e.settle(e.reserve(3), "PENDING_PAYMENT")
	e.settle(e.reserve(4), "PAID")
	want := e.expected().Available() // 50 − 4 − 4 − 3 = 39
	client, tokens := newAdminServer(t, e.svc)
	adminToken, _, err := tokens.Issue(uuid.New(), auth.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	userToken, _, err := tokens.Issue(uuid.New(), auth.RoleUser)
	if err != nil {
		t.Fatal(err)
	}

	// Too high (the dangerous direction: it would sell units that do not exist).
	e.setRedis(want + 7)
	sum, err := e.svc.ReconcileAll(e.ctx, reconcile.ModeReport, reconcile.SourceWorker)
	if err != nil || sum.Actions[reconcile.ActionReported] != 1 {
		t.Fatalf("worker run: %+v %v", sum, err)
	}
	if got, _ := e.redis(); got != want+7 {
		t.Fatalf("report mode changed redis to %d", got)
	}
	if n := e.count(`SELECT count(*) FROM stock_discrepancies WHERE category_id = $1 AND action = 'REPORTED' AND source = 'worker'
		AND expected = $2 AND actual = $3 AND applied IS NULL AND sold = 4 AND held = 4 AND pending_payment = 3`, e.catID, want, want+7); n != 1 {
		t.Fatalf("reported rows: %d", n)
	}

	if r := client.post("", e.catID, "?fix=true"); r.code != http.StatusUnauthorized {
		t.Fatalf("no token: %d %s", r.code, r.raw)
	}
	if r := client.post(userToken, e.catID, "?fix=true"); r.code != http.StatusForbidden {
		t.Fatalf("non-admin: %d %s", r.code, r.raw)
	}
	if got, _ := e.redis(); got != want+7 {
		t.Fatal("rejected requests changed redis")
	}
	if r := client.post(adminToken, e.catID, ""); r.code != http.StatusOK || r.res.Action != reconcile.ActionReported {
		t.Fatalf("admin report: %d %s", r.code, r.raw)
	}
	r := client.post(adminToken, e.catID, "?fix=true")
	if r.code != http.StatusOK || r.res.Action != reconcile.ActionFixed || r.res.Difference != 7 || r.res.Applied == nil || *r.res.Applied != want {
		t.Fatalf("admin fix (lower): %d %s", r.code, r.raw)
	}
	if got, _ := e.redis(); got != want {
		t.Fatalf("redis %d after fix, want %d", got, want)
	}

	// Too low: raising waits until the sale is quiet, because a deficit may just be work in flight.
	e.setRedis(want - 4)
	if r := client.post(adminToken, e.catID, "?fix=true"); r.code != http.StatusOK || r.res.Action != reconcile.ActionDeferred {
		t.Fatalf("admin fix (raise, busy): %d %s", r.code, r.raw)
	}
	if got, _ := e.redis(); got != want-4 {
		t.Fatalf("deferred fix changed redis to %d", got)
	}
	e.makeQuiet()
	if r := client.post(adminToken, e.catID, "?fix=true"); r.code != http.StatusOK || r.res.Action != reconcile.ActionFixed || r.res.Difference != -4 {
		t.Fatalf("admin fix (raise, quiet): %d %s", r.code, r.raw)
	}
	if got, _ := e.redis(); got != want {
		t.Fatalf("redis %d after raise, want %d", got, want)
	}
	if n := e.count(`SELECT count(*) FROM stock_discrepancies WHERE category_id = $1 AND source = 'admin' AND action = 'FIXED'`, e.catID); n != 2 {
		t.Fatalf("fixed rows: %d", n)
	}
	if n := e.count(`SELECT count(*) FROM stock_discrepancies WHERE category_id = $1 AND action = 'DEFERRED'`, e.catID); n != 1 {
		t.Fatalf("deferred rows: %d", n)
	}
	if r := client.post(adminToken, uuid.New(), "?fix=true"); r.code != http.StatusNotFound {
		t.Fatalf("unknown category: %d %s", r.code, r.raw)
	}
}

// Parallel admin fixes never apply the same correction twice.
func TestIntegrationReconcileParallelFixesCorrectOnce(t *testing.T) {
	e := newReconEnv(t, 40)
	e.reserve(2)
	client, tokens := newAdminServer(t, e.svc)
	adminToken, _, err := tokens.Issue(uuid.New(), auth.RoleAdmin)
	if err != nil {
		t.Fatal(err)
	}
	want := e.expected().Available()
	for round := range 5 {
		e.setRedis(want + 6)
		const n = 8
		replies := make([]reconcileReply, n)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				replies[i] = client.post(adminToken, e.catID, "?fix=true")
			}()
		}
		close(start)
		wg.Wait()
		fixed := 0
		for _, r := range replies {
			switch {
			case r.code == http.StatusOK && r.res.Action == reconcile.ActionFixed:
				fixed++
			case r.code == http.StatusOK && r.res.Action == reconcile.ActionInSync, r.code == http.StatusConflict:
			default:
				t.Fatalf("round %d: unexpected reply %d %s", round, r.code, r.raw)
			}
		}
		if got, _ := e.redis(); fixed != 1 || got != want {
			t.Fatalf("round %d: %d fixes, redis %d, want exactly 1 fix and %d", round, fixed, got, want)
		}
	}
}

// AC3 without a flush: fix mode running non-stop next to reservation and cancellation traffic never hands out
// or loses a unit. Reservations put Redis below expected until their row commits; cancellations put it below
// expected until their Redis release lands. With no real drift, every difference fix mode sees is such work in
// flight, so the end state must be exact and nothing may have been "fixed".
func TestIntegrationReconcileFixAlongsideReservationsDoesNotOverAllocate(t *testing.T) {
	e := newReconEnv(t, 40)
	const minRuns = 50
	var runs atomic.Int32
	stop := make(chan struct{})
	var stopOnce sync.Once
	halt := func() { stopOnce.Do(func() { close(stop) }) }
	deadline := time.AfterFunc(20*time.Second, halt)
	defer deadline.Stop()

	var reconWG sync.WaitGroup
	reconWG.Add(1)
	go func() {
		defer reconWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if _, err := e.svc.Reconcile(e.ctx, e.catID, reconcile.ModeFix, reconcile.SourceAdmin); err != nil &&
				!errors.Is(err, reconcile.ErrInProgress) {
				t.Errorf("reconcile: %v", err)
				halt()
				return
			}
			if runs.Add(1) >= minRuns {
				halt()
			}
		}
	}()

	var wg sync.WaitGroup
	var reservations, cancels atomic.Int32
	for i := range int32(30) {
		user := e.newUser()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				d, err := e.resv.Reserve(e.ctx, user, e.catID, 1+i%2)
				if err != nil && !errors.Is(err, reservation.ErrSoldOut) {
					t.Errorf("reserve: %v", err)
					return
				}
				if err == nil {
					reservations.Add(1)
				}
				select {
				case <-stop:
					return // keep the last reservation held
				default:
				}
				if err == nil {
					if _, err := e.resv.Cancel(e.ctx, user, d.ID); err != nil {
						t.Errorf("cancel: %v", err)
						return
					}
					cancels.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	reconWG.Wait()
	if runs.Load() < minRuns {
		t.Fatalf("only %d reconciliation runs overlapped the traffic", runs.Load())
	}

	held := e.sum32(`SELECT COALESCE(SUM(qty), 0)::INTEGER FROM reservations WHERE category_id = $1 AND status = 'HELD'`, e.catID)
	got, _ := e.redis()
	if held > e.quota || got+held != e.quota {
		t.Fatalf("held %d + redis %d != quota %d: reconciliation handed out or lost units", held, got, e.quota)
	}
	if n := e.count(`SELECT count(*) FROM stock_discrepancies WHERE category_id = $1 AND action = 'FIXED'`, e.catID); n != 0 {
		t.Fatalf("fix mode corrected %d differences that were only work in flight", n)
	}
	t.Logf("%d reconciliation runs alongside %d reservations and %d cancellations; deferred %d", runs.Load(),
		reservations.Load(), cancels.Load(),
		e.count(`SELECT count(*) FROM stock_discrepancies WHERE category_id = $1 AND action = 'DEFERRED'`, e.catID))
}

type stubGateway struct{}

func (stubGateway) CreateIntent(_ context.Context, req payment.IntentRequest) (payment.Intent, error) {
	return payment.Intent{PaymentRef: "pay_" + req.OrderID.String()}, nil
}

// Testing wajib: Redis is flushed in the middle of reservation traffic while reconciliation runs, everything
// held is then checked out and paid, and the total sold never exceeds the quota.
func TestIntegrationReconcileRedisFlushDuringTrafficNeverOversells(t *testing.T) {
	e := newReconEnv(t, 30)
	pool := testStack.Postgres.Pool
	users := make([]uuid.UUID, 90)
	for i := range users {
		users[i] = e.newUser()
	}

	trafficDone := make(chan struct{})
	var reconWG sync.WaitGroup
	reconWG.Add(1)
	go func() {
		defer reconWG.Done()
		for {
			select {
			case <-trafficDone:
				return
			default:
			}
			if _, err := e.svc.ReconcileAll(e.ctx, reconcile.ModeReport, reconcile.SourceWorker); err != nil {
				t.Errorf("reconcile: %v", err)
				return
			}
		}
	}()

	var started atomic.Int32
	var flushOnce sync.Once
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, u := range users {
		qty := int32(1)
		if i%2 == 1 {
			qty = 2
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if started.Add(1) == 20 {
				flushOnce.Do(func() {
					if err := testStack.Redis.Flush(e.ctx); err != nil {
						t.Errorf("flush: %v", err)
					}
				})
			}
			_, err := e.resv.Reserve(e.ctx, u, e.catID, qty)
			if err != nil && !errors.Is(err, reservation.ErrSoldOut) {
				t.Errorf("reserve: %v", err)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(trafficDone)
	reconWG.Wait()
	if _, err := e.svc.ReconcileAll(e.ctx, reconcile.ModeReport, reconcile.SourceWorker); err != nil {
		t.Fatal(err)
	}

	// Pay for everything that is held, through the real checkout and webhook services.
	log := discardLogger()
	checkout := order.NewCheckoutService(order.NewPostgresRepository(pool), pool, stubGateway{},
		order.CheckoutConfig{PaymentTTL: 15 * time.Minute, CallbackURL: "http://api.test/v1/webhooks/payment"}, log)
	webhooks := order.NewPaymentWebhookService(order.NewPaymentRepository(pool), pool, e.stock, log)
	rows, err := pool.Query(e.ctx, `SELECT id, user_id FROM reservations WHERE category_id = $1 AND status = 'HELD'`, e.catID)
	if err != nil {
		t.Fatal(err)
	}
	type held struct{ id, user uuid.UUID }
	var heldRows []held
	for rows.Next() {
		var h held
		if err := rows.Scan(&h.id, &h.user); err != nil {
			t.Fatal(err)
		}
		heldRows = append(heldRows, h)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	outcomes := map[order.WebhookOutcome]int{}
	for _, h := range heldRows {
		res, err := checkout.Checkout(e.ctx, h.user, h.id, uuid.NewString())
		if err != nil {
			t.Fatalf("checkout: %v", err)
		}
		out, err := webhooks.Process(e.ctx, order.PaymentEvent{EventID: uuid.NewString(), PaymentRef: *res.PaymentRef,
			OrderID: res.OrderID, Status: order.PaymentEventPaid, AmountIDR: res.Amount})
		if err != nil {
			t.Fatalf("pay: %v", err)
		}
		outcomes[out.Outcome]++
	}

	sold := e.sum32(`SELECT sold FROM ticket_categories WHERE id = $1`, e.catID)
	paidQty := e.sum32(`SELECT COALESCE(SUM(r.qty), 0)::INTEGER FROM orders o JOIN reservations r ON r.id = o.reservation_id
		WHERE r.category_id = $1 AND o.status = 'PAID'`, e.catID)
	if sold > e.quota || sold != paidQty {
		t.Fatalf("sold %d (paid qty %d) exceeds quota %d or disagrees with paid orders", sold, paidQty, e.quota)
	}
	if got, ok := e.redis(); !ok || got < 0 || got > e.quota {
		t.Fatalf("redis %d (ok=%v) outside [0, quota]", got, ok)
	}
	// From here on Redis must not offer more than PostgreSQL allows: a final fix run lowers any excess left by
	// reservations that were in flight at the flush (C9).
	if _, err := e.svc.ReconcileAll(e.ctx, reconcile.ModeFix, reconcile.SourceAdmin); err != nil {
		t.Fatal(err)
	}
	if got, _ := e.redis(); got > e.expected().Available() {
		t.Fatalf("redis %d still above expected %d after reconciliation", got, e.expected().Available())
	}
	t.Logf("held at the end of traffic: %d reservations; outcomes %v; sold %d/%d", len(heldRows), outcomes, sold, e.quota)
	if outcomes[order.OutcomePaid] == 0 {
		t.Fatal("no reservation was paid: the scenario did not exercise the sale")
	}
}
