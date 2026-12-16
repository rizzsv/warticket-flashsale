//go:build integration

package order

// Payment webhook (W3-04) against real PostgreSQL + Redis through the full HTTP stack. Every test ends with
// the stock invariant: sold + Redis remaining + HELD + PENDING_PAYMENT = quota (nothing lost, nothing oversold).

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

type pendingOrder struct {
	userID  uuid.UUID
	token   string
	resvID  uuid.UUID
	orderID uuid.UUID
	ref     string
	qty     int32
	amount  int64
}

// checkoutPending reserves qty and checks out, returning a PENDING_PAYMENT order with its payment_ref.
func (e *checkoutIntegrationEnv) checkoutPending(qty int32) pendingOrder {
	e.t.Helper()
	userID, token := e.newUser()
	resvID := e.reserve(userID, qty)
	resp := e.checkout(token, uuid.NewString(), resvID)
	if resp.status != http.StatusCreated {
		e.t.Fatalf("checkout: %d %s", resp.status, resp.body)
	}
	var res CheckoutResult
	if err := json.Unmarshal(resp.body, &res); err != nil || res.PaymentRef == nil {
		e.t.Fatalf("checkout result %s: %v", resp.body, err)
	}
	return pendingOrder{userID: userID, token: token, resvID: resvID, orderID: res.OrderID, ref: *res.PaymentRef,
		qty: qty, amount: res.Amount}
}

func (o pendingOrder) event(status string) PaymentEvent {
	ev := PaymentEvent{EventID: uuid.NewString(), PaymentRef: o.ref, OrderID: o.orderID, Status: status, AmountIDR: o.amount}
	if status == PaymentEventPaid {
		at := time.Now().UTC().Truncate(time.Second)
		ev.PaidAt = &at
	}
	return ev
}

func mustJSON(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// postWebhook sends body signed at signedAt (zero = now) with optional header overrides. Safe in goroutines.
func (e *checkoutIntegrationEnv) postWebhook(body []byte, signedAt time.Time, override func(h http.Header)) apiResponse {
	if signedAt.IsZero() {
		signedAt = time.Now()
	}
	req, err := http.NewRequestWithContext(e.ctx, http.MethodPost, e.api.URL+"/v1/webhooks/payment", bytes.NewReader(body))
	if err != nil {
		e.t.Errorf("build webhook request: %v", err)
		return apiResponse{}
	}
	ts, sig := e.signer.Sign(signedAt, body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhooksig.HeaderTimestamp, ts)
	req.Header.Set(webhooksig.HeaderSignature, sig)
	if override != nil {
		override(req.Header)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		e.t.Errorf("webhook request: %v", err)
		return apiResponse{}
	}
	var buf bytes.Buffer
	_, readErr := buf.ReadFrom(resp.Body)
	if closeErr := resp.Body.Close(); readErr == nil {
		readErr = closeErr
	}
	if readErr != nil {
		e.t.Errorf("read webhook response: %v", readErr)
	}
	return apiResponse{status: resp.StatusCode, body: buf.Bytes(), header: resp.Header}
}

func (e *checkoutIntegrationEnv) sendEvent(ev PaymentEvent) apiResponse {
	return e.postWebhook(mustJSON(e.t, ev), time.Time{}, nil)
}

type webhookAnswer struct {
	EventID string `json:"event_id"`
	Status  string `json:"status"`
	Outcome string `json:"outcome"`
}

func decodeWebhookAnswer(t *testing.T, r apiResponse) webhookAnswer {
	t.Helper()
	if r.status != http.StatusOK {
		t.Fatalf("webhook status %d body %s", r.status, r.body)
	}
	var a webhookAnswer
	if err := json.Unmarshal(r.body, &a); err != nil {
		t.Fatalf("decode %s: %v", r.body, err)
	}
	return a
}

func (e *checkoutIntegrationEnv) orderRow(id uuid.UUID) (status string, ref *string, paidAt *time.Time) {
	e.t.Helper()
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx, `SELECT status, payment_ref, paid_at FROM orders WHERE id = $1`, id).
		Scan(&status, &ref, &paidAt); err != nil {
		e.t.Fatalf("read order: %v", err)
	}
	return status, ref, paidAt
}

func (e *checkoutIntegrationEnv) sold() int32 {
	e.t.Helper()
	var sold int32
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx, `SELECT sold FROM ticket_categories WHERE id = $1`, e.catID).Scan(&sold); err != nil {
		e.t.Fatalf("read sold: %v", err)
	}
	return sold
}

// assertStockInvariant checks sold + Redis + HELD + PENDING_PAYMENT = quota for the env's category.
func (e *checkoutIntegrationEnv) assertStockInvariant() {
	e.t.Helper()
	held := e.count(`SELECT COALESCE(SUM(qty), 0) FROM reservations WHERE category_id = $1 AND status = 'HELD'`, e.catID)
	pending := e.count(`SELECT COALESCE(SUM(r.qty), 0) FROM orders o JOIN reservations r ON r.id = o.reservation_id
		WHERE r.category_id = $1 AND o.status = 'PENDING_PAYMENT'`, e.catID)
	sold, redis := int(e.sold()), int(e.remaining())
	if sold+redis+held+pending != int(e.quota) || sold > int(e.quota) {
		e.t.Fatalf("stock invariant broken: sold %d + redis %d + held %d + pending %d != quota %d", sold, redis, held, pending, e.quota)
	}
}

func (e *checkoutIntegrationEnv) outcomeOf(eventID string) string {
	e.t.Helper()
	var outcome *string
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx, `SELECT outcome FROM processed_webhooks WHERE event_id = $1`, eventID).Scan(&outcome); err != nil {
		e.t.Fatalf("read processed webhook: %v", err)
	}
	if outcome == nil {
		e.t.Fatal("processed webhook committed without an outcome")
	}
	return *outcome
}

// AC1: wrong signature or stale timestamp → 401 and nothing changes.
func TestIntegrationWebhookBadSignatureOrStaleTimestampIs401(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(2)
	body := mustJSON(t, o.event(PaymentEventPaid))
	foreign, err := webhooksig.NewSigner("a-different-secret-that-is-long-enough!!", 0)
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string]apiResponse{
		"no headers": env.postWebhook(body, time.Time{}, func(h http.Header) {
			h.Del(webhooksig.HeaderSignature)
			h.Del(webhooksig.HeaderTimestamp)
		}),
		"signed with another secret": env.postWebhook(body, time.Time{}, func(h http.Header) {
			ts, sig := foreign.Sign(time.Now(), body)
			h.Set(webhooksig.HeaderTimestamp, ts)
			h.Set(webhooksig.HeaderSignature, sig)
		}),
		"body tampered after signing": func() apiResponse {
			tampered := bytes.Replace(body, []byte(`"PAID"`), []byte(`"FAILED"`), 1)
			ts, sig := env.signer.Sign(time.Now(), body)
			return env.postWebhook(tampered, time.Time{}, func(h http.Header) {
				h.Set(webhooksig.HeaderTimestamp, ts)
				h.Set(webhooksig.HeaderSignature, sig)
			})
		}(),
		"stale timestamp (6 minutes old)": env.postWebhook(body, time.Now().Add(-6*time.Minute), nil),
		"timestamp 6 minutes in future":   env.postWebhook(body, time.Now().Add(6*time.Minute), nil),
	}
	for name, resp := range cases {
		if resp.status != http.StatusUnauthorized || !bytes.Contains(resp.body, []byte("INVALID_SIGNATURE")) {
			t.Errorf("%s: status %d body %s, want 401 INVALID_SIGNATURE", name, resp.status, resp.body)
		}
	}
	if status, _, paidAt := env.orderRow(o.orderID); status != string(StatusPendingPayment) || paidAt != nil {
		t.Fatalf("order changed by rejected webhooks: %s", status)
	}
	if n := env.count(`SELECT count(*) FROM processed_webhooks WHERE order_id = $1`, o.orderID); n != 0 {
		t.Fatalf("rejected webhooks recorded: %d", n)
	}
	if env.sold() != 0 || env.remaining() != env.quota-o.qty {
		t.Fatalf("stock changed: sold %d redis %d", env.sold(), env.remaining())
	}
	env.assertStockInvariant()

	// The same body correctly signed is accepted: the rejections above were about the signature only.
	if a := decodeWebhookAnswer(t, env.postWebhook(body, time.Time{}, nil)); a.Outcome != string(OutcomePaid) {
		t.Fatalf("valid delivery: %+v", a)
	}
}

// AC2: the same webhook 5× → PAID once, sold += qty once.
func TestIntegrationWebhookSameEventFiveTimesPaysOnce(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(3)
	body := mustJSON(t, o.event(PaymentEventPaid))
	var processed, duplicates int
	for range 5 {
		switch a := decodeWebhookAnswer(t, env.postWebhook(body, time.Time{}, nil)); a.Status {
		case "processed":
			processed++
			if a.Outcome != string(OutcomePaid) {
				t.Fatalf("outcome %s", a.Outcome)
			}
		case "duplicate":
			duplicates++
		default:
			t.Fatalf("answer %+v", a)
		}
	}
	if processed != 1 || duplicates != 4 {
		t.Fatalf("processed=%d duplicates=%d, want 1/4", processed, duplicates)
	}
	status, ref, paidAt := env.orderRow(o.orderID)
	if status != string(StatusPaid) || ref == nil || *ref != o.ref || paidAt == nil {
		t.Fatalf("order status=%s ref=%v paid_at=%v", status, ref, paidAt)
	}
	if env.sold() != o.qty {
		t.Fatalf("sold = %d, want %d", env.sold(), o.qty)
	}
	if n := env.count(`SELECT count(*) FROM processed_webhooks WHERE order_id = $1`, o.orderID); n != 1 {
		t.Fatalf("processed_webhooks rows = %d", n)
	}
	// Paying converts held stock into sold stock: Redis does not move.
	if env.remaining() != env.quota-o.qty {
		t.Fatalf("redis = %d, want %d", env.remaining(), env.quota-o.qty)
	}
	env.assertStockInvariant()
}

// Testing wajib: 10 goroutines send the same event in parallel → sold increases exactly once.
func TestIntegrationWebhookParallelDuplicatesSellExactlyOnce(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 30)
	for round := range 3 {
		o := env.checkoutPending(2)
		body := mustJSON(t, o.event(PaymentEventPaid))
		soldBefore := env.sold()

		const n = 10
		answers := make([]apiResponse, n)
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range n {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				answers[i] = env.postWebhook(body, time.Time{}, nil)
			}()
		}
		close(start)
		wg.Wait()

		processed := 0
		for _, r := range answers {
			if a := decodeWebhookAnswer(t, r); a.Status == "processed" {
				processed++
			} else if a.Status != "duplicate" {
				t.Fatalf("round %d: answer %+v", round, a)
			}
		}
		if processed != 1 {
			t.Fatalf("round %d: %d deliveries processed, want exactly 1", round, processed)
		}
		if got := env.sold() - soldBefore; got != o.qty {
			t.Fatalf("round %d: sold increased by %d, want %d", round, got, o.qty)
		}
		if status, _, _ := env.orderRow(o.orderID); status != string(StatusPaid) {
			t.Fatalf("round %d: order %s", round, status)
		}
		env.assertStockInvariant()
	}
}

// AC3: FAILED → order FAILED and the held stock returns to Redis, exactly once.
func TestIntegrationWebhookFailedReturnsStockOnce(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(4)
	if env.remaining() != env.quota-4 {
		t.Fatalf("precondition: redis %d", env.remaining())
	}
	if a := decodeWebhookAnswer(t, env.sendEvent(o.event(PaymentEventFailed))); a.Outcome != string(OutcomeFailed) {
		t.Fatalf("answer %+v", a)
	}
	if status, _, paidAt := env.orderRow(o.orderID); status != string(StatusFailed) || paidAt != nil {
		t.Fatalf("order %s paid_at %v", status, paidAt)
	}
	if env.remaining() != env.quota || env.sold() != 0 {
		t.Fatalf("redis %d sold %d, want %d/0", env.remaining(), env.sold(), env.quota)
	}
	// A second, distinct FAILED event (gateway retry with a new id) must not return the stock again.
	second := o.event(PaymentEventFailed)
	if a := decodeWebhookAnswer(t, env.sendEvent(second)); a.Outcome != string(OutcomeIgnored) {
		t.Fatalf("second FAILED: %+v", a)
	}
	if env.remaining() != env.quota {
		t.Fatalf("stock released twice: redis %d", env.remaining())
	}
	if got := env.outcomeOf(second.EventID); got != string(OutcomeIgnored) {
		t.Fatalf("recorded outcome %s", got)
	}
	env.assertStockInvariant()
}

// AC4: PAID after the order expired → PAID_AFTER_EXPIRY, nothing sold, stock not taken back: no oversell.
func TestIntegrationWebhookPaidAfterExpiryIsFlaggedWithoutOverselling(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 3)
	o := env.checkoutPending(3) // the whole quota
	if _, err := orderStack.Postgres.Pool.Exec(env.ctx,
		`UPDATE orders SET pay_before = now() - interval '1 second' WHERE id = $1`, o.orderID); err != nil {
		t.Fatal(err)
	}
	sweeper := NewExpirySweeper(env.repo, orderStack.Postgres.Pool, env.stock, time.Second, 10, discardLogger())
	if res, err := sweeper.SweepOnce(env.ctx); err != nil || res.ExpiredCount != 1 {
		t.Fatalf("sweep: %+v %v", res, err)
	}
	if env.remaining() != env.quota {
		t.Fatalf("expiry must return the stock, redis %d", env.remaining())
	}
	// Someone else now holds the whole quota again.
	other := env.checkoutPending(3)

	late := o.event(PaymentEventPaid)
	if a := decodeWebhookAnswer(t, env.sendEvent(late)); a.Outcome != string(OutcomePaidAfterExpiry) {
		t.Fatalf("late payment answer %+v", a)
	}
	status, ref, paidAt := env.orderRow(o.orderID)
	if status != string(StatusPaidAfterExpiry) || ref == nil || paidAt == nil {
		t.Fatalf("order status=%s ref=%v paid_at=%v", status, ref, paidAt)
	}
	if env.sold() != 0 {
		t.Fatalf("late payment sold tickets: sold %d", env.sold())
	}
	// The other buyer can still pay: the late payment did not consume their stock.
	if a := decodeWebhookAnswer(t, env.sendEvent(other.event(PaymentEventPaid))); a.Outcome != string(OutcomePaid) {
		t.Fatalf("other buyer: %+v", a)
	}
	if env.sold() != 3 {
		t.Fatalf("sold %d, want 3", env.sold())
	}
	env.assertStockInvariant()
}

// Race of AC4: the expiry sweeper and a PAID webhook hit the same overdue order at once. Exactly one wins and
// stock stays consistent either way.
func TestIntegrationWebhookVsExpirySweeperRace(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 60)
	sweeper := NewExpirySweeper(env.repo, orderStack.Postgres.Pool, env.stock, time.Second, 10, discardLogger())
	var paidWins, expiryWins int
	for round := range 20 {
		o := env.checkoutPending(2)
		if _, err := orderStack.Postgres.Pool.Exec(env.ctx,
			`UPDATE orders SET pay_before = now() - interval '1 millisecond' WHERE id = $1`, o.orderID); err != nil {
			t.Fatal(err)
		}
		soldBefore := env.sold()
		var wg sync.WaitGroup
		start := make(chan struct{})
		var answer apiResponse
		wg.Add(2)
		go func() {
			defer wg.Done()
			<-start
			if _, err := sweeper.SweepOnce(env.ctx); err != nil {
				t.Errorf("sweep: %v", err)
			}
		}()
		go func() {
			defer wg.Done()
			<-start
			answer = env.sendEvent(o.event(PaymentEventPaid))
		}()
		close(start)
		wg.Wait()

		a := decodeWebhookAnswer(t, answer)
		status, _, _ := env.orderRow(o.orderID)
		switch {
		case a.Outcome == string(OutcomePaid) && status == string(StatusPaid):
			paidWins++
			if env.sold()-soldBefore != o.qty {
				t.Fatalf("round %d: paid but sold +%d", round, env.sold()-soldBefore)
			}
		case a.Outcome == string(OutcomePaidAfterExpiry) && status == string(StatusPaidAfterExpiry):
			expiryWins++
			if env.sold() != soldBefore {
				t.Fatalf("round %d: expired but sold changed", round)
			}
		default:
			t.Fatalf("round %d: inconsistent result outcome=%s status=%s", round, a.Outcome, status)
		}
		env.assertStockInvariant()
	}
	t.Logf("webhook vs sweeper: paid first %d, expiry first %d", paidWins, expiryWins)
}

// Webhooks arrive out of order: rules on the current state decide, not arrival order.
func TestIntegrationWebhookOutOfOrderEvents(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)

	paidFirst := env.checkoutPending(2)
	decodeWebhookAnswer(t, env.sendEvent(paidFirst.event(PaymentEventPaid)))
	if a := decodeWebhookAnswer(t, env.sendEvent(paidFirst.event(PaymentEventFailed))); a.Outcome != string(OutcomeIgnored) {
		t.Fatalf("FAILED after PAID: %+v", a)
	}
	if status, _, _ := env.orderRow(paidFirst.orderID); status != string(StatusPaid) {
		t.Fatalf("FAILED after PAID changed the order to %s", status)
	}
	if a := decodeWebhookAnswer(t, env.sendEvent(paidFirst.event(PaymentEventPaid))); a.Outcome != string(OutcomeIgnored) {
		t.Fatalf("second PAID event: %+v", a)
	}

	failedFirst := env.checkoutPending(1)
	decodeWebhookAnswer(t, env.sendEvent(failedFirst.event(PaymentEventFailed)))
	if a := decodeWebhookAnswer(t, env.sendEvent(failedFirst.event(PaymentEventPaid))); a.Outcome != string(OutcomeRefundRequired) {
		t.Fatalf("PAID after FAILED: %+v", a)
	}
	if status, _, _ := env.orderRow(failedFirst.orderID); status != string(StatusFailed) {
		t.Fatalf("PAID after FAILED changed the order to %s", status)
	}
	if env.sold() != 2 {
		t.Fatalf("sold %d, want 2 (only the first order)", env.sold())
	}
	env.assertStockInvariant()
}

// Conflict C5: the webhook arrives before checkout stored payment_ref. It is resolved by the signed order_id,
// attaches the reference, and checkout then reports the already-paid order instead of 409.
func TestIntegrationWebhookBeforePaymentRefIsStored(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, token := env.newUser()
	resvID := env.reserve(userID, 2)
	var webhookAnswerBody []byte
	env.gw.onIntent = func(orderID, ref string) {
		if _, stored, _ := env.orderRow(uuid.MustParse(orderID)); stored != nil {
			t.Errorf("precondition: payment_ref already stored")
		}
		ev := PaymentEvent{EventID: uuid.NewString(), PaymentRef: ref, OrderID: uuid.MustParse(orderID),
			Status: PaymentEventPaid, AmountIDR: 2 * env.priceIDR}
		webhookAnswerBody = env.sendEvent(ev).body
	}

	resp := env.checkout(token, uuid.NewString(), resvID)
	if resp.status != http.StatusCreated {
		t.Fatalf("checkout: %d %s (webhook answered %s)", resp.status, resp.body, webhookAnswerBody)
	}
	var res CheckoutResult
	if err := json.Unmarshal(resp.body, &res); err != nil {
		t.Fatal(err)
	}
	if res.Status != StatusPaid || res.PaymentRef == nil || *res.PaymentRef != "pay_"+res.OrderID.String() {
		t.Fatalf("checkout result %s", resp.body)
	}
	if !bytes.Contains(webhookAnswerBody, []byte(`"outcome":"PAID"`)) {
		t.Fatalf("webhook answer %s", webhookAnswerBody)
	}
	if env.sold() != 2 {
		t.Fatalf("sold %d", env.sold())
	}
	env.assertStockInvariant()
}

// The signed payload is still checked against the database.
func TestIntegrationWebhookMismatchAndUnknownOrder(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(1)
	other := env.checkoutPending(1)

	wrongAmount := o.event(PaymentEventPaid)
	wrongAmount.AmountIDR = 1
	wrongOrder := o.event(PaymentEventPaid)
	wrongOrder.OrderID = other.orderID
	unknown := PaymentEvent{EventID: uuid.NewString(), PaymentRef: "pay_nobody", OrderID: uuid.New(),
		Status: PaymentEventPaid, AmountIDR: 1}

	for name, c := range map[string]struct {
		ev   PaymentEvent
		want WebhookOutcome
	}{
		"amount differs":        {wrongAmount, OutcomeMismatch},
		"order_id of other one": {wrongOrder, OutcomeMismatch},
		"unknown order":         {unknown, OutcomeUnknownOrder},
	} {
		if a := decodeWebhookAnswer(t, env.sendEvent(c.ev)); a.Outcome != string(c.want) {
			t.Fatalf("%s: %+v, want %s", name, a, c.want)
		}
		if got := env.outcomeOf(c.ev.EventID); got != string(c.want) {
			t.Fatalf("%s: recorded %s", name, got)
		}
	}
	for _, id := range []uuid.UUID{o.orderID, other.orderID} {
		if status, _, _ := env.orderRow(id); status != string(StatusPendingPayment) {
			t.Fatalf("order %s changed to %s", id, status)
		}
	}
	if env.sold() != 0 {
		t.Fatalf("sold %d", env.sold())
	}
	env.assertStockInvariant()
}

// Conflict C9 guard: if Redis ever over-allocated, a PAID that would push sold past quota sells nothing.
func TestIntegrationWebhookQuotaGuardNeverOversells(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 5)
	o := env.checkoutPending(2)
	// Simulate over-allocation: the category is already sold out in PostgreSQL.
	if _, err := orderStack.Postgres.Pool.Exec(env.ctx, `UPDATE ticket_categories SET sold = quota WHERE id = $1`, env.catID); err != nil {
		t.Fatal(err)
	}
	ev := o.event(PaymentEventPaid)
	if a := decodeWebhookAnswer(t, env.sendEvent(ev)); a.Outcome != string(OutcomeRefundRequired) {
		t.Fatalf("answer %+v", a)
	}
	status, ref, _ := env.orderRow(o.orderID)
	if status != string(StatusPendingPayment) || ref == nil || *ref != o.ref {
		t.Fatalf("order status=%s ref=%v", status, ref)
	}
	if env.sold() != env.quota {
		t.Fatalf("sold %d exceeds or differs from quota %d", env.sold(), env.quota)
	}
}

func TestIntegrationWebhookSignedButInvalidPayloadIs400(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(1)
	badStatus := o.event(PaymentEventPaid)
	badStatus.Status = "REFUNDED"
	for name, body := range map[string][]byte{
		"not json":       []byte(`{"event_id":`),
		"invalid status": mustJSON(t, badStatus),
		"missing fields": []byte(`{"event_id":"x"}`),
	} {
		if r := env.postWebhook(body, time.Time{}, nil); r.status != http.StatusBadRequest {
			t.Fatalf("%s: status %d body %s", name, r.status, r.body)
		}
	}
	if n := env.count(`SELECT count(*) FROM processed_webhooks WHERE order_id = $1 OR event_id = 'x'`, o.orderID); n != 0 {
		t.Fatalf("invalid payloads recorded: %d", n)
	}
	if status, _, _ := env.orderRow(o.orderID); status != string(StatusPendingPayment) {
		t.Fatalf("order changed to %s", status)
	}
}

// A delivery whose processing is aborted commits nothing, so the gateway's retry still applies the payment.
func TestIntegrationWebhookAbortedProcessingCommitsNothing(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(1)
	svc := NewPaymentWebhookService(NewPaymentRepository(orderStack.Postgres.Pool), orderStack.Postgres.Pool, env.stock, discardLogger())
	ctx, cancel := context.WithCancel(env.ctx)
	cancel()
	if _, err := svc.Process(ctx, o.event(PaymentEventPaid)); err == nil {
		t.Fatal("canceled context must abort processing")
	}
	// Nothing was committed, so a later delivery of a fresh event still pays the order.
	if n := env.count(`SELECT count(*) FROM processed_webhooks WHERE order_id = $1`, o.orderID); n != 0 {
		t.Fatalf("aborted processing left %d rows", n)
	}
	if a := decodeWebhookAnswer(t, env.sendEvent(o.event(PaymentEventPaid))); a.Outcome != string(OutcomePaid) {
		t.Fatalf("retry: %+v", a)
	}
	env.assertStockInvariant()
}

// Deterministic half of the race above: while a webhook transaction holds an overdue order, the sweeper skips
// it (SKIP LOCKED) instead of expiring it underneath the payment, and the payment then completes normally.
func TestIntegrationSweeperSkipsOrderLockedByWebhook(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(2)
	if _, err := orderStack.Postgres.Pool.Exec(env.ctx,
		`UPDATE orders SET pay_before = now() - interval '1 second' WHERE id = $1`, o.orderID); err != nil {
		t.Fatal(err)
	}
	pool := orderStack.Postgres.Pool
	tx, err := pool.Begin(env.ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer rollbackQuietly(env.ctx, tx)
	repo := NewPaymentRepository(pool).WithTx(tx)
	locked, err := repo.LockOrderForPaymentByRef(env.ctx, o.ref)
	if err != nil || locked.ID != o.orderID {
		t.Fatalf("lock: %+v %v", locked, err)
	}

	sweeper := NewExpirySweeper(env.repo, pool, env.stock, time.Second, 10, discardLogger())
	if res, err := sweeper.SweepOnce(env.ctx); err != nil || res.ExpiredCount != 0 {
		t.Fatalf("sweeper touched a locked order: %+v %v", res, err)
	}

	// Finish the payment inside the held transaction, as the webhook service would.
	if ok, err := repo.IncrementSoldWithinQuota(env.ctx, locked.CategoryID, locked.Qty); err != nil || !ok {
		t.Fatalf("increment sold: %v %v", ok, err)
	}
	if err := repo.TransitionOrder(env.ctx, o.orderID, StatusPendingPayment, StatusPaid, o.ref, nil); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(env.ctx); err != nil {
		t.Fatal(err)
	}
	if res, err := sweeper.SweepOnce(env.ctx); err != nil || res.ExpiredCount != 0 {
		t.Fatalf("sweeper expired a paid order: %+v %v", res, err)
	}
	if status, _, _ := env.orderRow(o.orderID); status != string(StatusPaid) {
		t.Fatalf("order %s", status)
	}
	env.assertStockInvariant()
}
