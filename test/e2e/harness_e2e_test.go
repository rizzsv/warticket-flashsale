//go:build e2e

// Package e2e_test drives the real API over HTTP (httptest.NewServer, wired by internal/app exactly like
// cmd/api), the payment simulator (also over HTTP, sending signed webhooks back to the API) and the real worker
// loops, against PostgreSQL and Redis in Testcontainers. Run with `make test-e2e`.
package e2e_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/app"
	"github.com/rizzsv/warticket-flashsale/internal/paysim"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

// Secrets are random per run: nothing in the suite depends on their value.
var (
	e2eWebhookSecret = randomSecret()
	e2eJWTSecret     = randomSecret()
)

func randomSecret() string {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

const (
	e2ePassword = "E2e-Password-123"
	// sweepEvery keeps the worker's expiry sweepers fast so expiry scenarios finish in milliseconds.
	sweepEvery = 100 * time.Millisecond
	// waitFor bounds every wait for asynchronous work (webhooks, sweepers).
	waitFor = 15 * time.Second
)

var stack *testutil.Stack

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	s, err := testutil.StartStack(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start e2e testcontainers stack: %v\n", err)
		os.Exit(1)
	}
	stack = s

	code := m.Run()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := stack.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close e2e testcontainers stack: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

// webhookReply is one answer of the API to a webhook delivery, as the simulator received it.
type webhookReply struct {
	Code    int
	EventID string `json:"event_id"`
	Status  string `json:"status"`
	Outcome string `json:"outcome"`
}

type webhookLog struct {
	mu      sync.Mutex
	replies []webhookReply
}

func (l *webhookLog) total() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.replies)
}

func (l *webhookLog) forEvent(eventID string) []webhookReply {
	l.mu.Lock()
	defer l.mu.Unlock()
	var out []webhookReply
	for _, r := range l.replies {
		if r.EventID == eventID {
			out = append(out, r)
		}
	}
	return out
}

type captureWriter struct {
	http.ResponseWriter
	code int
	body bytes.Buffer
}

func (c *captureWriter) WriteHeader(code int) {
	c.code = code
	c.ResponseWriter.WriteHeader(code)
}

func (c *captureWriter) Write(b []byte) (int, error) {
	c.body.Write(b)
	return c.ResponseWriter.Write(b)
}

// recordWebhooks observes the webhook endpoint's answers without changing them.
func recordWebhooks(next http.Handler, log *webhookLog) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/webhooks/payment" {
			next.ServeHTTP(w, r)
			return
		}
		cw := &captureWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(cw, r)
		var reply webhookReply
		if err := json.Unmarshal(cw.body.Bytes(), &reply); err != nil {
			reply = webhookReply{} // not JSON: only the status code is recorded
		}
		reply.Code = cw.code
		log.mu.Lock()
		log.replies = append(log.replies, reply)
		log.mu.Unlock()
	})
}

type options struct {
	chaos paysim.Chaos
	// env overrides the API configuration below, e.g. to restore the production rate limits.
	env map[string]string
}

// env is one running system: API, simulator and worker, sharing the containers.
type env struct {
	t          *testing.T
	ctx        context.Context
	api        string
	paysim     string
	intents    *paysim.IntentStore
	dispatcher *paysim.Dispatcher
	webhooks   *webhookLog
	stopWorker func()
	stopped    bool
	categories []category
	admin      string
}

type category struct {
	ID      uuid.UUID
	EventID uuid.UUID
	Quota   int32
	Price   int64
}

func testLogger() *slog.Logger {
	if os.Getenv("E2E_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// newEnv starts a fresh system on empty containers. At the end of the test it lets pending webhooks finish,
// stops the worker, and checks the stock invariant of every category the test created.
func newEnv(t *testing.T, opts options) *env {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	if err := stack.Reset(ctx); err != nil {
		t.Fatalf("reset containers: %v", err)
	}
	log := testLogger()

	simSigner, err := webhooksig.NewSigner(e2eWebhookSecret, 0)
	if err != nil {
		t.Fatal(err)
	}
	dispatcher, err := paysim.NewDispatcher(paysim.DispatcherConfig{
		Timeout: 5 * time.Second, MaxAttempts: 5, BackoffBase: 50 * time.Millisecond,
	}, simSigner, log)
	if err != nil {
		t.Fatal(err)
	}
	intents := paysim.NewIntentStore()
	simSrv := httptest.NewServer(paysim.NewServer(intents, dispatcher, opts.chaos, nil, log).Handler())
	t.Cleanup(simSrv.Close)

	apiSrv := httptest.NewUnstartedServer(nil)
	apiURL := "http://" + apiSrv.Listener.Addr().String()
	environ := map[string]string{
		"APP_ENV":                "staging",
		"HTTP_PORT":              "8082",
		"DATABASE_URL":           stack.Postgres.DSN,
		"REDIS_URL":              stack.Redis.URL,
		"AMQP_URL":               "amqp://unused:unused@127.0.0.1:5672/",
		"JWT_SECRET":             e2eJWTSecret,
		"PAYMENT_WEBHOOK_SECRET": e2eWebhookSecret,
		"PAYMENT_BASE_URL":       simSrv.URL,
		"PAYMENT_CALLBACK_URL":   apiURL + "/v1/webhooks/payment",
		"SWEEPER_INTERVAL":       sweepEvery.String(),
		"QUEUE_ADMIT_INTERVAL":   "50ms",
		"LOG_FORMAT":             "text",
		// Every simulated buyer connects from 127.0.0.1 and some scenarios retry reservations on purpose, so the
		// W5-02 rate limits are lifted here; TestRateLimit_* runs with the real rules.
		"RATE_LIMIT_RESERVATION": "1000000/1m",
		"RATE_LIMIT_QUEUE_JOIN":  "1000000/1m",
		"RATE_LIMIT_CATALOG":     "1000000/1m",
	}
	maps.Copy(environ, opts.env)
	cfg, err := config.Parse(environ)
	if err != nil {
		t.Fatalf("config: %v", err)
	}
	deps := app.Deps{Config: cfg, Pool: stack.Postgres.Pool, Redis: stack.Redis.Client, Log: log}
	apiSigner, err := webhooksig.NewSigner(e2eWebhookSecret, webhooksig.DefaultTolerance)
	if err != nil {
		t.Fatal(err)
	}
	handler, err := app.NewAPI(ctx, deps, apiSigner)
	if err != nil {
		t.Fatalf("build api: %v", err)
	}
	hooks := &webhookLog{}
	apiSrv.Config.Handler = recordWebhooks(handler, hooks)
	apiSrv.Start()
	t.Cleanup(apiSrv.Close)

	workerCtx, stopWorker := context.WithCancel(context.Background())
	workerDone := make(chan error, 1)
	go func() { workerDone <- app.RunWorker(workerCtx, deps) }()

	e := &env{t: t, ctx: ctx, api: apiURL, paysim: simSrv.URL, intents: intents, dispatcher: dispatcher, webhooks: hooks}
	e.stopWorker = func() {
		if e.stopped {
			return
		}
		e.stopped = true
		stopWorker()
		if err := <-workerDone; err != nil {
			t.Errorf("worker: %v", err)
		}
	}
	// Runs before the servers close (cleanups are LIFO).
	t.Cleanup(func() {
		e.quiesce()
		for _, c := range e.categories {
			e.assertStockInvariant(c)
		}
	})
	e.admin = e.newAdmin()
	return e
}

// quiesce delivers every webhook still scheduled (duplicates, retries) and stops the worker, so that nothing
// is in flight when the invariant is checked.
func (e *env) quiesce() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	if err := e.dispatcher.Shutdown(ctx); err != nil {
		e.t.Errorf("pending webhooks: %v", err)
	}
	e.stopWorker()
}

// assertStockInvariant checks sold + Redis stock + HELD + PENDING_PAYMENT = quota (RIZ-26 step 3).
func (e *env) assertStockInvariant(c category) {
	e.t.Helper()
	var sold, held, pending int32
	err := stack.Postgres.Pool.QueryRow(e.ctx, `
		SELECT c.sold,
		       COALESCE((SELECT SUM(qty) FROM reservations WHERE category_id = c.id AND status = 'HELD'), 0)::INTEGER,
		       COALESCE((SELECT SUM(r.qty) FROM orders o JOIN reservations r ON r.id = o.reservation_id
		                 WHERE r.category_id = c.id AND o.status = 'PENDING_PAYMENT'), 0)::INTEGER
		FROM ticket_categories c WHERE c.id = $1`, c.ID).Scan(&sold, &held, &pending)
	if err != nil {
		e.t.Errorf("invariant query: %v", err)
		return
	}
	redisStock, ok, err := stock.NewRedisStore(stack.Redis.Client).GetRemaining(e.ctx, c.ID)
	if err != nil || !ok {
		e.t.Errorf("invariant: redis stock missing (ok=%v err=%v)", ok, err)
		return
	}
	if sold > c.Quota || sold+redisStock+held+pending != c.Quota {
		e.t.Errorf("stock invariant broken for %s: sold %d + redis %d + held %d + pending %d != quota %d",
			c.ID, sold, redisStock, held, pending, c.Quota)
	}
}

// ---- HTTP helpers ----

type response struct {
	Code   int
	Header http.Header
	Body   []byte
}

func (r response) decode(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal(r.Body, v); err != nil {
		t.Fatalf("decode %s: %v", r.Body, err)
	}
}

func (r response) errorCode() string {
	var body struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if err := json.Unmarshal(r.Body, &body); err != nil {
		return ""
	}
	return body.Error.Code
}

// do sends a request. It reports transport errors with t.Errorf so it is safe from any goroutine.
func (e *env) do(method, url, token string, body any, header map[string]string) response {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			e.t.Errorf("encode: %v", err)
			return response{}
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(e.ctx, method, url, rd)
	if err != nil {
		e.t.Errorf("request: %v", err)
		return response{}
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range header {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Errorf("%s %s: %v", method, url, err)
		return response{}
	}
	defer func() {
		if cerr := resp.Body.Close(); cerr != nil {
			e.t.Errorf("close body: %v", cerr)
		}
	}()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Errorf("read body: %v", err)
	}
	return response{Code: resp.StatusCode, Header: resp.Header, Body: b}
}

func (e *env) expect(r response, code int, what string) {
	e.t.Helper()
	if r.Code != code {
		e.t.Fatalf("%s: got %d %s, want %d", what, r.Code, r.Body, code)
	}
}

type user struct {
	ID    uuid.UUID
	Token string
}

func (e *env) register(email string) user {
	e.t.Helper()
	r := e.do(http.MethodPost, e.api+"/v1/auth/register", "", map[string]string{"email": email, "password": e2ePassword}, nil)
	e.expect(r, http.StatusCreated, "register")
	return e.login(email)
}

func (e *env) login(email string) user {
	e.t.Helper()
	r := e.do(http.MethodPost, e.api+"/v1/auth/login", "", map[string]string{"email": email, "password": e2ePassword}, nil)
	e.expect(r, http.StatusOK, "login")
	var body struct {
		AccessToken string `json:"access_token"`
		User        struct {
			ID uuid.UUID `json:"id"`
		} `json:"user"`
	}
	r.decode(e.t, &body)
	return user{ID: body.User.ID, Token: body.AccessToken}
}

// newUser registers and logs in a buyer through the API.
func (e *env) newUser() user {
	e.t.Helper()
	return e.register("buyer-" + uuid.NewString() + "@e2e.test")
}

// newUsers registers n buyers in parallel (bcrypt dominates the cost).
func (e *env) newUsers(n int) []user {
	e.t.Helper()
	users := make([]user, n)
	var wg sync.WaitGroup
	errs := make(chan string, n)
	for i := range users {
		wg.Add(1)
		go func() {
			defer wg.Done()
			email := "buyer-" + uuid.NewString() + "@e2e.test"
			r := e.do(http.MethodPost, e.api+"/v1/auth/register", "", map[string]string{"email": email, "password": e2ePassword}, nil)
			if r.Code != http.StatusCreated {
				errs <- fmt.Sprintf("register: %d %s", r.Code, r.Body)
				return
			}
			r = e.do(http.MethodPost, e.api+"/v1/auth/login", "", map[string]string{"email": email, "password": e2ePassword}, nil)
			var body struct {
				AccessToken string `json:"access_token"`
				User        struct {
					ID uuid.UUID `json:"id"`
				} `json:"user"`
			}
			if r.Code != http.StatusOK || json.Unmarshal(r.Body, &body) != nil {
				errs <- fmt.Sprintf("login: %d %s", r.Code, r.Body)
				return
			}
			users[i] = user{ID: body.User.ID, Token: body.AccessToken}
		}()
	}
	wg.Wait()
	close(errs)
	for msg := range errs {
		e.t.Fatal(msg)
	}
	return users
}

// newAdmin registers a user and grants it the admin role. There is no HTTP endpoint to grant roles; this is
// the same direct grant cmd/seed performs.
func (e *env) newAdmin() string {
	e.t.Helper()
	email := "admin-" + uuid.NewString() + "@e2e.test"
	e.register(email)
	if _, err := stack.Postgres.Pool.Exec(e.ctx, `UPDATE users SET role = 'admin' WHERE email = $1`, email); err != nil {
		e.t.Fatal(err)
	}
	return e.login(email).Token
}

// newCategory creates a published event with one category on sale now, through the admin API.
func (e *env) newCategory(quota int32) category {
	e.t.Helper()
	now := time.Now().UTC()
	const price = 150_000
	r := e.do(http.MethodPost, e.api+"/v1/admin/events", e.admin, map[string]any{
		"name":           "E2E " + uuid.NewString()[:8],
		"venue":          "Stadion E2E",
		"starts_at":      now.Add(48 * time.Hour),
		"sale_starts_at": now.Add(-time.Minute),
		"sale_ends_at":   now.Add(time.Hour),
		"status":         "PUBLISHED",
		"categories":     []map[string]any{{"name": "Festival", "price_idr": price, "quota": quota}},
	}, nil)
	e.expect(r, http.StatusCreated, "create event")
	var body struct {
		ID         uuid.UUID `json:"id"`
		Categories []struct {
			ID uuid.UUID `json:"id"`
		} `json:"categories"`
	}
	r.decode(e.t, &body)
	if len(body.Categories) != 1 {
		e.t.Fatalf("create event: %s", r.Body)
	}
	c := category{ID: body.Categories[0].ID, EventID: body.ID, Quota: quota, Price: price}
	e.categories = append(e.categories, c)
	return c
}

type reservationBody struct {
	ID     uuid.UUID `json:"id"`
	Qty    int32     `json:"qty"`
	Status string    `json:"status"`
}

type queueView struct {
	Status            string `json:"status"`
	Position          int64  `json:"position"`
	RetryAfterSeconds int    `json:"retry_after_seconds"`
	AdmissionToken    string `json:"admission_token"`
}

// queue joins (join) or reads the user's place in the event's waiting room.
func (e *env) queue(u user, eventID uuid.UUID, join bool) response {
	if join {
		return e.do(http.MethodPost, e.api+"/v1/events/"+eventID.String()+"/queue/join", u.Token, nil, nil)
	}
	return e.do(http.MethodGet, e.api+"/v1/events/"+eventID.String()+"/queue/status", u.Token, nil, nil)
}

// admit joins the event's waiting room and polls until the worker admits the user (W5-01); it returns the
// admission token POST /v1/reservations needs.
func (e *env) admit(u user, eventID uuid.UUID) string {
	e.t.Helper()
	r := e.queue(u, eventID, true)
	e.expect(r, http.StatusOK, "join queue")
	deadline := time.Now().Add(15 * time.Second)
	for {
		var v queueView
		r.decode(e.t, &v)
		if v.Status == "ADMITTED" && v.AdmissionToken != "" {
			return v.AdmissionToken
		}
		if time.Now().After(deadline) {
			e.t.Fatalf("not admitted within 15 s: %s", r.Body)
		}
		time.Sleep(50 * time.Millisecond) // shorter than retry_after: the test worker admits every 50 ms
		r = e.queue(u, eventID, false)
		e.expect(r, http.StatusOK, "queue status")
	}
}

// reserveWith posts a reservation with the given admission token ("" sends none).
func (e *env) reserveWith(u user, c category, qty int32, queueToken string) response {
	var h map[string]string
	if queueToken != "" {
		h = map[string]string{"X-Queue-Token": queueToken}
	}
	return e.do(http.MethodPost, e.api+"/v1/reservations", u.Token, map[string]any{"category_id": c.ID, "qty": qty}, h)
}

// reserve goes through the waiting room and reserves.
func (e *env) reserve(u user, c category, qty int32) reservationBody {
	e.t.Helper()
	r := e.reserveWith(u, c, qty, e.admit(u, c.EventID))
	e.expect(r, http.StatusCreated, "reserve")
	var body reservationBody
	r.decode(e.t, &body)
	return body
}

type checkoutBody struct {
	OrderID    uuid.UUID `json:"order_id"`
	Status     string    `json:"status"`
	Amount     int64     `json:"amount"`
	PaymentRef *string   `json:"payment_ref"`
}

func (e *env) checkout(u user, reservationID uuid.UUID, key string) response {
	return e.do(http.MethodPost, e.api+"/v1/checkout", u.Token, map[string]any{"reservation_id": reservationID},
		map[string]string{"Idempotency-Key": key})
}

func (e *env) mustCheckout(u user, reservationID uuid.UUID) checkoutBody {
	e.t.Helper()
	r := e.checkout(u, reservationID, uuid.NewString())
	e.expect(r, http.StatusCreated, "checkout")
	var body checkoutBody
	r.decode(e.t, &body)
	if body.PaymentRef == nil {
		e.t.Fatalf("checkout without payment_ref: %s", r.Body)
	}
	return body
}

type payBody struct {
	EventID string `json:"event_id"`
}

// pay settles the intent at the simulator, as the buyer would on the gateway's page. result is "success",
// "failed" or "" (random, by the simulator's fail rate). The webhook follows asynchronously.
func (e *env) pay(ref, result string) response {
	url := e.paysim + "/intents/" + ref + "/pay"
	if result != "" {
		url += "?result=" + result
	}
	return e.do(http.MethodPost, url, "", nil, nil)
}

func (e *env) mustPay(ref, result string) string {
	e.t.Helper()
	r := e.pay(ref, result)
	e.expect(r, http.StatusAccepted, "pay")
	var body payBody
	r.decode(e.t, &body)
	return body.EventID
}

// ---- state helpers ----

func (e *env) orderStatus(orderID uuid.UUID) string {
	e.t.Helper()
	var s string
	if err := stack.Postgres.Pool.QueryRow(e.ctx, `SELECT status FROM orders WHERE id = $1`, orderID).Scan(&s); err != nil {
		e.t.Fatalf("order status: %v", err)
	}
	return s
}

func (e *env) count(q string, args ...any) int {
	e.t.Helper()
	var n int
	if err := stack.Postgres.Pool.QueryRow(e.ctx, q, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", strings.TrimSpace(q), err)
	}
	return n
}

func (e *env) sum32(q string, args ...any) int32 {
	e.t.Helper()
	var n int32
	if err := stack.Postgres.Pool.QueryRow(e.ctx, q, args...).Scan(&n); err != nil {
		e.t.Fatalf("%s: %v", strings.TrimSpace(q), err)
	}
	return n
}

func (e *env) sold(c category) int32 {
	e.t.Helper()
	var n int32
	if err := stack.Postgres.Pool.QueryRow(e.ctx, `SELECT sold FROM ticket_categories WHERE id = $1`, c.ID).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func (e *env) redisStock(c category) int32 {
	e.t.Helper()
	v, ok, err := stock.NewRedisStore(stack.Redis.Client).GetRemaining(e.ctx, c.ID)
	if err != nil || !ok {
		e.t.Fatalf("redis stock: ok=%v err=%v", ok, err)
	}
	return v
}

// eventually polls cond until it holds or waitFor passes. It replaces fixed sleeps when waiting for webhooks
// and sweepers.
func (e *env) eventually(what string, cond func() bool) {
	e.t.Helper()
	deadline := time.Now().Add(waitFor)
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for !cond() {
		if time.Now().After(deadline) {
			e.t.Fatalf("timed out after %s waiting for %s", waitFor, what)
		}
		<-tick.C
	}
}

func (e *env) waitOrderStatus(orderID uuid.UUID, want string) {
	e.t.Helper()
	e.eventually("order "+orderID.String()+" to become "+want, func() bool { return e.orderStatus(orderID) == want })
}
