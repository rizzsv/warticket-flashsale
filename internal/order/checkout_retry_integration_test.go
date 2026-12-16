//go:build integration

package order

// Audit of PR #17: Idempotency-Key (RIZ-21) vs. payment gateway failure after the checkout transaction
// commits (RIZ-22). Every test drives the real HTTP stack: RequireAuth -> idempotency middleware backed by
// PostgreSQL -> checkout service -> PostgreSQL + Redis, with an in-test payment gateway.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
)

// idempotencyRow reads the stored state of (user, key). found=false means no row exists.
func (e *checkoutIntegrationEnv) idempotencyRow(userID uuid.UUID, key string) (status string, code *int32, found bool) {
	e.t.Helper()
	var c *int32
	err := orderStack.Postgres.Pool.QueryRow(e.ctx,
		`SELECT status, response_code FROM idempotency_keys WHERE user_id = $1 AND key = $2`, userID, key).Scan(&status, &c)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return "", nil, false
		}
		e.t.Fatalf("read idempotency key: %v", err)
	}
	return status, c, true
}

func (e *checkoutIntegrationEnv) storedPaymentRef(resvID uuid.UUID) *string {
	e.t.Helper()
	var ref *string
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx,
		`SELECT payment_ref FROM orders WHERE reservation_id = $1`, resvID).Scan(&ref); err != nil {
		e.t.Fatalf("read payment_ref: %v", err)
	}
	return ref
}

func codeString(c *int32) string {
	if c == nil {
		return "NULL"
	}
	return fmt.Sprint(*c)
}

func decodeResult(t *testing.T, body []byte) CheckoutResult {
	t.Helper()
	var r CheckoutResult
	if err := json.Unmarshal(body, &r); err != nil {
		t.Fatalf("decode checkout result %q: %v", body, err)
	}
	return r
}

func errorCodeOf(t *testing.T, body []byte) (string, map[string]string) {
	t.Helper()
	var env struct {
		Error struct {
			Code    string            `json:"code"`
			Details map[string]string `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatalf("decode error body %q: %v", body, err)
	}
	return env.Error.Code, env.Error.Details
}

// Scenario 1-5 from the audit request: K1 -> order committed -> gateway fails -> 502 -> retry K1 resumes.
func TestIntegrationAudit502IsNotStoredAndSameKeyRetryResumesSameOrder(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 2)
	k1 := uuid.NewString()
	env.gw.failNext.Store(1)

	// 1-3: first attempt commits the order, the gateway fails, the API answers 502.
	first := env.checkout(token, k1, resvID)
	if first.status != http.StatusBadGateway {
		t.Fatalf("first attempt status = %d body=%s, want 502", first.status, first.body)
	}
	code, details := errorCodeOf(t, first.body)
	if code != "PAYMENT_GATEWAY_UNAVAILABLE" || details["order_id"] == "" {
		t.Fatalf("502 must name the committed order: code=%s details=%v", code, details)
	}
	if n := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1 AND payment_ref IS NULL`, resvID); n != 1 {
		t.Fatalf("the order must be committed without payment_ref, found %d", n)
	}

	// The hypothesis under audit: is the 502 persisted as COMPLETED? It must not exist at all.
	if status, c, found := env.idempotencyRow(userID, k1); found {
		t.Fatalf("502 must not be stored: found idempotency row status=%s code=%s", status, codeString(c))
	}

	// 4-5: retry with K1 reaches the handler (not a replay) and resumes the same order.
	retry := env.checkout(token, k1, resvID)
	if retry.status != http.StatusCreated {
		t.Fatalf("retry status = %d body=%s, want 201", retry.status, retry.body)
	}
	if retry.header.Get(idempotency.HeaderReplayed) != "" {
		t.Fatal("retry after 502 must execute the handler, not replay a stored response")
	}
	got := decodeResult(t, retry.body)
	if got.OrderID.String() != details["order_id"] || got.PaymentRef == nil || got.Status != StatusPendingPayment {
		t.Fatalf("retry must resume order %s with a payment_ref: %s", details["order_id"], retry.body)
	}
	if n := env.count(`SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d, want 1 (no duplicate)", n)
	}
	if n := env.count(`SELECT count(*) FROM order_items`); n != 1 {
		t.Fatalf("order_items = %d, want 1", n)
	}

	// Now the success is the stored outcome of K1: replayed byte-for-byte, with no new gateway call.
	status, c, found := env.idempotencyRow(userID, k1)
	if !found || status != "COMPLETED" || c == nil || *c != http.StatusCreated {
		t.Fatalf("K1 must be COMPLETED with 201 after the successful retry: found=%v status=%s code=%s", found, status, codeString(c))
	}
	callsBefore := env.gw.calls.Load()
	replay := env.checkout(token, k1, resvID)
	if replay.status != http.StatusCreated || replay.header.Get(idempotency.HeaderReplayed) != "true" ||
		!bytes.Equal(replay.body, retry.body) {
		t.Fatalf("third K1 call must replay the 201: status=%d replayed=%q", replay.status, replay.header.Get(idempotency.HeaderReplayed))
	}
	if env.gw.calls.Load() != callsBefore {
		t.Fatal("a replay must not call the gateway")
	}
	// Stock is held exactly once for the single order; nothing sold yet.
	if rem := env.remaining(); rem != env.quota-2 {
		t.Fatalf("redis remaining = %d, want %d", rem, env.quota-2)
	}
	env.assertNoRPCInsideTx()
}

// Concurrent retries with K1 after a 502: one execution, no duplicate order or intent.
func TestIntegrationAuditConcurrentSameKeyRetriesAfter502(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 1)
	k1 := uuid.NewString()
	env.gw.failNext.Store(1)

	if first := env.checkout(token, k1, resvID); first.status != http.StatusBadGateway {
		t.Fatalf("first attempt status = %d, want 502", first.status)
	}
	callsAfter502 := env.gw.calls.Load()
	env.gw.delay = 300 * time.Millisecond // keep the winning retry IN_PROGRESS while the others arrive

	const n = 10
	responses := make([]apiResponse, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(n)
	for i := range n {
		go func() {
			defer wg.Done()
			<-start
			responses[i] = env.checkout(token, k1, resvID)
		}()
	}
	close(start)
	wg.Wait()

	var executed, replayed, inProgress int
	var body201 []byte
	for i, r := range responses {
		switch {
		case r.status == http.StatusCreated && r.header.Get(idempotency.HeaderReplayed) == "":
			executed++
		case r.status == http.StatusCreated:
			replayed++
		case r.status == http.StatusConflict:
			if code, _ := errorCodeOf(t, r.body); code != "IDEMPOTENCY_IN_PROGRESS" {
				t.Fatalf("response %d: 409 must be IDEMPOTENCY_IN_PROGRESS, got %s", i, code)
			}
			inProgress++
			continue
		default:
			t.Fatalf("response %d: unexpected status %d body=%s", i, r.status, r.body)
		}
		if body201 == nil {
			body201 = r.body
		} else if !bytes.Equal(body201, r.body) {
			t.Fatalf("all 201 responses must be identical:\n%s\n%s", body201, r.body)
		}
	}
	if executed != 1 {
		t.Fatalf("exactly one retry may execute the handler, got %d (replayed=%d in_progress=%d)", executed, replayed, inProgress)
	}
	if got := env.gw.calls.Load() - callsAfter502; got != 1 {
		t.Fatalf("gateway calls after the 502 = %d, want 1", got)
	}
	if c := env.count(`SELECT count(*) FROM orders`); c != 1 {
		t.Fatalf("orders = %d, want 1", c)
	}
	if ref := env.storedPaymentRef(resvID); ref == nil {
		t.Fatal("payment_ref must be stored")
	}
	t.Logf("concurrent K1 retries: executed=%d replayed=%d in_progress=%d", executed, replayed, inProgress)
}

// crashingCheckouter simulates a process that dies after the service returned but before the HTTP layer
// finished: the middleware never runs Complete/Release, so the key is left IN_PROGRESS with the dead token.
// The "zombie" goroutine is parked until release is closed, then finishes late with its stale token.
type crashingCheckouter struct {
	inner   Checkouter
	once    sync.Once
	crashed chan struct{}
	release chan struct{}
}

func newCrashingCheckouter(inner Checkouter) *crashingCheckouter {
	return &crashingCheckouter{inner: inner, crashed: make(chan struct{}), release: make(chan struct{})}
}

func (c *crashingCheckouter) Checkout(ctx context.Context, userID, reservationID uuid.UUID, key string) (CheckoutResult, error) {
	res, err := c.inner.Checkout(ctx, userID, reservationID, key)
	first := false
	c.once.Do(func() { first = true })
	if first {
		close(c.crashed)
		<-c.release
	}
	return res, err
}

func TestIntegrationAuditCrashAfterCommitRecoversWithSameKey(t *testing.T) {
	cases := []struct {
		name        string
		gatewayFail bool // crash after commit but without a payment_ref vs. after payment_ref was stored
	}{
		{name: "crash after commit, gateway failed, no payment_ref", gatewayFail: true},
		{name: "crash after payment_ref stored, before idempotency Complete", gatewayFail: false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			const lockTimeout = time.Second
			var crash *crashingCheckouter
			env := newCheckoutIntegrationEnvWith(t, 10, envOptions{
				lockTimeout: lockTimeout,
				wrap: func(inner Checkouter) Checkouter {
					crash = newCrashingCheckouter(inner)
					return crash
				},
			})
			userID, token := env.newUser()
			resvID := env.reserve(userID, 1)
			k1 := uuid.NewString()
			if tc.gatewayFail {
				env.gw.failNext.Store(1)
			}

			// The first request "crashes": the client never gets an answer.
			zombieDone := make(chan apiResponse, 1)
			go func() { zombieDone <- env.checkout(token, k1, resvID) }()
			<-crash.crashed

			if n := env.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resvID); n != 1 {
				t.Fatalf("order must be committed before the crash, found %d", n)
			}
			if status, _, found := env.idempotencyRow(userID, k1); !found || status != "IN_PROGRESS" {
				t.Fatalf("crashed request must leave K1 IN_PROGRESS: found=%v status=%s", found, status)
			}

			// Within the lock timeout a retry is told to wait; it must not create anything.
			early := env.checkout(token, k1, resvID)
			if code, _ := errorCodeOf(t, early.body); early.status != http.StatusConflict || code != "IDEMPOTENCY_IN_PROGRESS" {
				t.Fatalf("retry inside lock timeout: status=%d code=%s, want 409 IDEMPOTENCY_IN_PROGRESS", early.status, code)
			}

			// After the lock timeout the same-payload retry takes the key over and resumes the order.
			time.Sleep(lockTimeout + 300*time.Millisecond)
			recovered := env.checkout(token, k1, resvID)
			if recovered.status != http.StatusCreated || recovered.header.Get(idempotency.HeaderReplayed) != "" {
				t.Fatalf("recovery status=%d replayed=%q body=%s, want executed 201",
					recovered.status, recovered.header.Get(idempotency.HeaderReplayed), recovered.body)
			}
			got := decodeResult(t, recovered.body)
			if got.PaymentRef == nil || *got.PaymentRef != "pay_"+got.OrderID.String() {
				t.Fatalf("recovered checkout must carry the order's payment_ref: %s", recovered.body)
			}
			if n := env.count(`SELECT count(*) FROM orders`); n != 1 {
				t.Fatalf("orders = %d, want 1", n)
			}

			// The zombie wakes up late with its dead lock token: it must not overwrite or delete K1.
			close(crash.release)
			select {
			case <-zombieDone:
			case <-time.After(10 * time.Second):
				t.Fatal("zombie request never finished")
			}
			status, c, found := env.idempotencyRow(userID, k1)
			if !found || status != "COMPLETED" || c == nil || *c != http.StatusCreated {
				t.Fatalf("K1 must stay COMPLETED/201 from the recovery: found=%v status=%s code=%s", found, status, codeString(c))
			}
			replay := env.checkout(token, k1, resvID)
			if replay.status != http.StatusCreated || !bytes.Equal(replay.body, recovered.body) ||
				replay.header.Get(idempotency.HeaderReplayed) != "true" {
				t.Fatalf("K1 must replay the recovery response, got status=%d body=%s", replay.status, replay.body)
			}
			if ref := env.storedPaymentRef(resvID); ref == nil || *ref != *got.PaymentRef {
				t.Fatalf("stored payment_ref %v must equal the returned one %s", ref, *got.PaymentRef)
			}
		})
	}
}

// The gateway creates the intent but the client times out: outcome unknown to the API. The retry must
// converge on the same intent, never two intents or two orders.
func TestIntegrationAuditGatewayTimeoutWithUnknownOutcomeConverges(t *testing.T) {
	env := newCheckoutIntegrationEnvWith(t, 10, envOptions{paymentTimeout: 300 * time.Millisecond})
	userID, token := env.newUser()
	resvID := env.reserve(userID, 1)
	k1 := uuid.NewString()
	env.gw.hangFor = time.Second
	env.gw.hangNext.Store(1)

	first := env.checkout(token, k1, resvID)
	if first.status != http.StatusBadGateway {
		t.Fatalf("timed-out attempt status = %d body=%s, want 502", first.status, first.body)
	}
	_, details := errorCodeOf(t, first.body)
	orderID := details["order_id"]

	env.gw.mu.Lock()
	refAtGateway, created := env.gw.intents[orderID]
	env.gw.mu.Unlock()
	if !created {
		t.Fatal("precondition: the gateway must have created the intent despite the client timeout")
	}
	if ref := env.storedPaymentRef(resvID); ref != nil {
		t.Fatalf("the API cannot know the timed-out ref yet, but stored %q", *ref)
	}
	if _, _, found := env.idempotencyRow(userID, k1); found {
		t.Fatal("the 502 after a timeout must not be stored")
	}

	retry := env.checkout(token, k1, resvID)
	if retry.status != http.StatusCreated {
		t.Fatalf("retry status = %d body=%s", retry.status, retry.body)
	}
	got := decodeResult(t, retry.body)
	if got.OrderID.String() != orderID || got.PaymentRef == nil || *got.PaymentRef != refAtGateway {
		t.Fatalf("retry must converge on the intent created during the timeout (%s): %s", refAtGateway, retry.body)
	}

	env.gw.mu.Lock()
	intents := len(env.gw.intents)
	keys := append([]string(nil), env.gw.idemKeys[orderID]...)
	env.gw.mu.Unlock()
	if intents != 1 {
		t.Fatalf("gateway intents = %d, want 1", intents)
	}
	if len(keys) != 2 || keys[0] != orderID || keys[1] != orderID {
		t.Fatalf("both intent calls must carry Idempotency-Key = order_id, got %v", keys)
	}
	if n := env.count(`SELECT count(*) FROM orders`); n != 1 {
		t.Fatalf("orders = %d, want 1", n)
	}
	if ref := env.storedPaymentRef(resvID); ref == nil || *ref != refAtGateway {
		t.Fatalf("stored payment_ref %v, want %s", ref, refAtGateway)
	}
}
