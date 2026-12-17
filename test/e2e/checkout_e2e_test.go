//go:build e2e

package e2e_test

// W3-06 (RIZ-26): end-to-end proof that a buyer is never charged twice and a ticket is never sold twice.
// Every test ends with the stock invariant sold + Redis + HELD + PENDING_PAYMENT = quota (see newEnv).

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/paysim"
)

// Double submit: the same Idempotency-Key sent in parallel creates one order and one payment intent.
func TestCheckout_DoubleSubmit_SameKey_CreatesOneOrder(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	buyer := e.newUser()
	resv := e.reserve(buyer, c, 2)

	const n = 10
	key := uuid.NewString()
	replies := make([]response, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			replies[i] = e.checkout(buyer, resv.ID, key)
		}()
	}
	close(start)
	wg.Wait()

	var orderID uuid.UUID
	created := 0
	for _, r := range replies {
		switch {
		case r.Code == http.StatusCreated:
			var body checkoutBody
			r.decode(t, &body)
			if orderID != uuid.Nil && body.OrderID != orderID {
				t.Fatalf("two orders for one key: %s and %s", orderID, body.OrderID)
			}
			orderID = body.OrderID
			created++
		case r.Code == http.StatusConflict && r.errorCode() == "IDEMPOTENCY_IN_PROGRESS":
		default:
			t.Fatalf("unexpected reply %d %s", r.Code, r.Body)
		}
	}
	if created == 0 {
		t.Fatal("no request completed the checkout")
	}
	if got := e.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resv.ID); got != 1 {
		t.Fatalf("orders for the reservation: %d, want 1", got)
	}
	if got := e.intents.Count(); got != 1 {
		t.Fatalf("payment intents at the gateway: %d, want 1", got)
	}
}

// Retry with the same key after the first answer: the stored answer is replayed, nothing new is created.
func TestCheckout_RetrySameKey_ReplaysResponseWithoutNewIntent(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	buyer := e.newUser()
	resv := e.reserve(buyer, c, 1)
	key := uuid.NewString()

	first := e.checkout(buyer, resv.ID, key)
	e.expect(first, http.StatusCreated, "first checkout")
	for range 3 {
		again := e.checkout(buyer, resv.ID, key)
		e.expect(again, http.StatusCreated, "retried checkout")
		if again.Header.Get("Idempotent-Replayed") != "true" || string(again.Body) != string(first.Body) {
			t.Fatalf("retry was not a replay: header %q body %s", again.Header.Get("Idempotent-Replayed"), again.Body)
		}
	}
	if got := e.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resv.ID); got != 1 {
		t.Fatalf("orders: %d, want 1", got)
	}
	if got := e.intents.Count(); got != 1 {
		t.Fatalf("payment intents: %d, want 1 (duplicate intent)", got)
	}
}

// Different keys for the same reservation, in parallel: one order, every other request 409.
func TestCheckout_DifferentKeysSameReservation_OneOrderRestConflict(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	buyer := e.newUser()
	resv := e.reserve(buyer, c, 2)

	const n = 8
	replies := make([]response, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			replies[i] = e.checkout(buyer, resv.ID, uuid.NewString())
		}()
	}
	close(start)
	wg.Wait()

	created := 0
	for _, r := range replies {
		switch {
		case r.Code == http.StatusCreated:
			created++
		case r.Code == http.StatusConflict && r.errorCode() == "ORDER_ALREADY_EXISTS":
		default:
			t.Fatalf("unexpected reply %d %s", r.Code, r.Body)
		}
	}
	if created != 1 {
		t.Fatalf("%d checkouts succeeded, want exactly 1", created)
	}
	if got := e.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resv.ID); got != 1 {
		t.Fatalf("orders: %d, want 1", got)
	}
	if got := e.intents.Count(); got != 1 {
		t.Fatalf("payment intents: %d, want 1", got)
	}
}

// Every webhook is delivered twice (chaos duplicate 100%): the order is paid once and sold grows by qty once.
func TestWebhook_Duplicate_MarksPaidOnce(t *testing.T) {
	e := newEnv(t, options{chaos: paysim.Chaos{DuplicateRate: 1}})
	c := e.newCategory(10)
	buyer := e.newUser()
	resv := e.reserve(buyer, c, 3)
	ord := e.mustCheckout(buyer, resv.ID)

	eventID := e.mustPay(*ord.PaymentRef, "success")
	e.waitOrderStatus(ord.OrderID, "PAID")
	e.eventually("both deliveries of the event", func() bool { return len(e.webhooks.forEvent(eventID)) >= 2 })

	processed, duplicates := 0, 0
	for _, r := range e.webhooks.forEvent(eventID) {
		switch {
		case r.Code == http.StatusOK && r.Status == "processed" && r.Outcome == "PAID":
			processed++
		case r.Code == http.StatusOK && r.Status == "duplicate":
			duplicates++
		default:
			t.Fatalf("unexpected webhook reply %+v", r)
		}
	}
	if processed != 1 || duplicates < 1 {
		t.Fatalf("processed %d, duplicate %d: want exactly one processed and at least one duplicate", processed, duplicates)
	}
	if got := e.sold(c); got != 3 {
		t.Fatalf("sold %d, want 3", got)
	}
	if got := e.count(`SELECT count(*) FROM processed_webhooks WHERE order_id = $1`, ord.OrderID); got != 1 {
		t.Fatalf("processed webhook rows: %d, want 1", got)
	}
	if got := e.count(`SELECT count(*) FROM orders WHERE id = $1 AND paid_at IS NOT NULL`, ord.OrderID); got != 1 {
		t.Fatal("paid_at not set")
	}
}

// A FAILED payment returns the units to stock.
func TestWebhook_Failed_ReturnsStock(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(5)
	buyer := e.newUser()
	resv := e.reserve(buyer, c, 2)
	if got := e.redisStock(c); got != 3 {
		t.Fatalf("redis after reserve: %d, want 3", got)
	}
	ord := e.mustCheckout(buyer, resv.ID)

	e.mustPay(*ord.PaymentRef, "failed")
	e.waitOrderStatus(ord.OrderID, "FAILED")
	e.eventually("stock back in redis", func() bool { return e.redisStock(c) == 5 })
	if got := e.sold(c); got != 0 {
		t.Fatalf("sold %d after a failed payment", got)
	}
	// The released units can be bought again.
	other := e.newUser()
	e.reserve(other, c, 4)
}

// Checkout after the reservation hold ran out: 410, no order, no intent; the worker returns the stock.
func TestCheckout_ExpiredReservation_Returns410(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(5)
	buyer := e.newUser()
	resv := e.reserve(buyer, c, 2)

	// The hold is 10 minutes; move its deadline into the past instead of waiting.
	if _, err := stack.Postgres.Pool.Exec(e.ctx, `UPDATE reservations SET expires_at = now() - interval '1 second' WHERE id = $1`, resv.ID); err != nil {
		t.Fatal(err)
	}
	r := e.checkout(buyer, resv.ID, uuid.NewString())
	if r.Code != http.StatusGone || r.errorCode() != "RESERVATION_EXPIRED" {
		t.Fatalf("checkout of an expired reservation: %d %s, want 410 RESERVATION_EXPIRED", r.Code, r.Body)
	}
	if got := e.count(`SELECT count(*) FROM orders WHERE reservation_id = $1`, resv.ID); got != 0 {
		t.Fatalf("orders: %d, want 0", got)
	}
	if got := e.intents.Count(); got != 0 {
		t.Fatalf("payment intents: %d, want 0", got)
	}

	e.eventually("the worker to expire the reservation", func() bool {
		r := e.do(http.MethodGet, e.api+"/v1/reservations/"+resv.ID.String(), buyer.Token, nil, nil)
		var body reservationBody
		return r.Code == http.StatusOK && json.Unmarshal(r.Body, &body) == nil && body.Status == "EXPIRED"
	})
	e.eventually("stock back in redis", func() bool { return e.redisStock(c) == 5 })
	r = e.checkout(buyer, resv.ID, uuid.NewString())
	if r.Code != http.StatusGone {
		t.Fatalf("checkout after the sweep: %d %s, want 410", r.Code, r.Body)
	}
}

// PAID arrives after the order expired and its units were sold to someone else: PAID_AFTER_EXPIRY, no
// oversell, sold unchanged.
func TestWebhook_PaidAfterOrderExpired_NoOversell(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(2)
	late, onTime := e.newUser(), e.newUser()

	lateResv := e.reserve(late, c, 2)
	lateOrder := e.mustCheckout(late, lateResv.ID)
	// The payment window is 15 minutes; move it into the past and let the worker expire the order.
	if _, err := stack.Postgres.Pool.Exec(e.ctx, `UPDATE orders SET pay_before = now() - interval '1 second' WHERE id = $1`, lateOrder.OrderID); err != nil {
		t.Fatal(err)
	}
	e.waitOrderStatus(lateOrder.OrderID, "EXPIRED")
	e.eventually("expired units back in redis", func() bool { return e.redisStock(c) == 2 })

	// Someone else buys the whole quota.
	onTimeOrder := e.mustCheckout(onTime, e.reserve(onTime, c, 2).ID)
	e.mustPay(*onTimeOrder.PaymentRef, "success")
	e.waitOrderStatus(onTimeOrder.OrderID, "PAID")

	// The late buyer completes the payment at the gateway anyway.
	eventID := e.mustPay(*lateOrder.PaymentRef, "success")
	e.waitOrderStatus(lateOrder.OrderID, "PAID_AFTER_EXPIRY")
	replies := e.webhooks.forEvent(eventID)
	if len(replies) == 0 || replies[0].Code != http.StatusOK || replies[0].Outcome != "PAID_AFTER_EXPIRY" {
		t.Fatalf("late webhook replies: %+v", replies)
	}
	if got := e.sold(c); got != 2 {
		t.Fatalf("sold %d, want 2 (quota): the late payment must not sell tickets", got)
	}
	if got := e.redisStock(c); got != 0 {
		t.Fatalf("redis %d, want 0", got)
	}
}

func sign(secret, ts string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(ts + "." + string(body)))
	return hex.EncodeToString(mac.Sum(nil))
}

// Forged, missing or stale signatures are rejected with 401 and change nothing.
func TestWebhook_ForgedSignature_Returns401(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(5)
	buyer := e.newUser()
	ord := e.mustCheckout(buyer, e.reserve(buyer, c, 1).ID)

	body, err := json.Marshal(map[string]any{
		"event_id": uuid.NewString(), "payment_ref": *ord.PaymentRef, "order_id": ord.OrderID,
		"status": "PAID", "amount": ord.Amount, "paid_at": time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	now := strconv.FormatInt(time.Now().Unix(), 10)
	stale := strconv.FormatInt(time.Now().Add(-10*time.Minute).Unix(), 10)
	cases := []struct {
		name    string
		headers map[string]string
	}{
		{"wrong secret", map[string]string{"X-Timestamp": now, "X-Signature": sign("attacker-secret-0123456789abcdef0123456789", now, body)}},
		{"no signature", map[string]string{"X-Timestamp": now}},
		{"stale timestamp, right secret", map[string]string{"X-Timestamp": stale, "X-Signature": sign(e2eWebhookSecret, stale, body)}},
		{"signature of another body", map[string]string{"X-Timestamp": now, "X-Signature": sign(e2eWebhookSecret, now, []byte("{}"))}},
	}
	for _, tc := range cases {
		req, err := http.NewRequestWithContext(e.ctx, http.MethodPost, e.api+"/v1/webhooks/payment", bytes.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		for k, v := range tc.headers {
			req.Header.Set(k, v)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		if err := resp.Body.Close(); err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("%s: got %d, want 401", tc.name, resp.StatusCode)
		}
	}
	if got := e.orderStatus(ord.OrderID); got != "PENDING_PAYMENT" {
		t.Fatalf("order %s after forged webhooks", got)
	}
	if got := e.count(`SELECT count(*) FROM processed_webhooks WHERE order_id = $1`, ord.OrderID); got != 0 {
		t.Fatalf("forged webhooks recorded: %d", got)
	}
	if got := e.sold(c); got != 0 {
		t.Fatalf("sold %d after forged webhooks", got)
	}
	// The genuine webhook still works.
	e.mustPay(*ord.PaymentRef, "success")
	e.waitOrderStatus(ord.OrderID, "PAID")
}

// Flash sale: more buyers than tickets, all at once, through a hostile gateway (random failures, duplicate and
// delayed webhooks). Nothing is oversold and every counter agrees at the end.
func TestFlashSale_ConcurrentBuyersHostileGateway_NoOversell(t *testing.T) {
	e := newEnv(t, options{chaos: paysim.Chaos{FailRate: 0.3, DuplicateRate: 0.5, DelayMax: 200 * time.Millisecond}})
	c := e.newCategory(12)
	buyers := e.newUsers(20)

	type purchase struct {
		order   uuid.UUID
		qty     int32
		soldOut bool
	}
	results := make([]purchase, len(buyers))
	// Everyone goes through the waiting room first (W5-01), then all reserve at once.
	tokens := make([]string, len(buyers))
	for i, b := range buyers {
		tokens[i] = e.admit(b, c.EventID)
	}
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, b := range buyers {
		qty := int32(1)
		if i%2 == 1 {
			qty = 2
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			r := e.reserveWith(b, c, qty, tokens[i])
			if r.Code == http.StatusConflict && r.errorCode() == "SOLD_OUT" {
				results[i] = purchase{soldOut: true}
				return
			}
			var resv reservationBody
			if r.Code != http.StatusCreated || json.Unmarshal(r.Body, &resv) != nil {
				t.Errorf("reserve: %d %s", r.Code, r.Body)
				return
			}
			r = e.checkout(b, resv.ID, uuid.NewString())
			var ord checkoutBody
			if r.Code != http.StatusCreated || json.Unmarshal(r.Body, &ord) != nil || ord.PaymentRef == nil {
				t.Errorf("checkout: %d %s", r.Code, r.Body)
				return
			}
			if r := e.pay(*ord.PaymentRef, ""); r.Code != http.StatusAccepted {
				t.Errorf("pay: %d %s", r.Code, r.Body)
				return
			}
			results[i] = purchase{order: ord.OrderID, qty: qty}
		}()
	}
	close(start)
	wg.Wait()
	if t.Failed() {
		t.FailNow()
	}

	var reserved int32
	soldOut := 0
	for _, p := range results {
		if p.soldOut {
			soldOut++
			continue
		}
		reserved += p.qty
		e.eventually("order "+p.order.String()+" to settle", func() bool {
			s := e.orderStatus(p.order)
			return s == "PAID" || s == "FAILED"
		})
	}
	if reserved > c.Quota || soldOut == 0 {
		t.Fatalf("reserved %d of quota %d with %d sold-out answers: the sale was not contended or oversold", reserved, c.Quota, soldOut)
	}
	e.quiesce() // every duplicate and delayed webhook has arrived

	paidQty := e.sum32(`SELECT COALESCE(SUM(r.qty), 0)::INTEGER FROM orders o JOIN reservations r ON r.id = o.reservation_id
		WHERE r.category_id = $1 AND o.status = 'PAID'`, c.ID)
	if sold := e.sold(c); sold != paidQty || sold > c.Quota {
		t.Fatalf("sold %d, paid qty %d, quota %d", sold, paidQty, c.Quota)
	}
	if got := e.count(`SELECT count(*) FROM orders o JOIN reservations r ON r.id = o.reservation_id
		WHERE r.category_id = $1 AND o.status NOT IN ('PAID', 'FAILED')`, c.ID); got != 0 {
		t.Fatalf("%d orders not settled", got)
	}
	// Reconciliation agrees that Redis and PostgreSQL match.
	r := e.do(http.MethodPost, e.api+"/v1/admin/categories/"+c.ID.String()+"/reconcile", e.admin, nil, nil)
	var rec struct {
		Action string `json:"action"`
	}
	if r.Code != http.StatusOK || json.Unmarshal(r.Body, &rec) != nil || rec.Action != "IN_SYNC" {
		t.Fatalf("reconcile after the sale: %d %s, want IN_SYNC", r.Code, r.Body)
	}
	t.Logf("%d buyers, %d sold out, %d units reserved, %d paid, %d webhook deliveries", len(buyers), soldOut, reserved, paidQty, e.webhooks.total())
}
