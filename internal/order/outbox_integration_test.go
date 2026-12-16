//go:build integration

package order

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

// outboxRow is one outbox_events row as stored.
type outboxRow struct {
	id            uuid.UUID
	aggregateType string
	eventType     string
	payload       []byte
	published     bool
}

func (e *checkoutIntegrationEnv) outboxRows(orderID uuid.UUID) []outboxRow {
	e.t.Helper()
	rows, err := orderStack.Postgres.Pool.Query(e.ctx, `SELECT id, aggregate_type, event_type, payload, published_at IS NOT NULL
		FROM outbox_events WHERE aggregate_id = $1 ORDER BY created_at, event_type`, orderID)
	if err != nil {
		e.t.Fatal(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (outboxRow, error) {
		var o outboxRow
		return o, r.Scan(&o.id, &o.aggregateType, &o.eventType, &o.payload, &o.published)
	})
	if err != nil {
		e.t.Fatal(err)
	}
	return out
}

func (e *checkoutIntegrationEnv) outboxCount(eventType string) int {
	e.t.Helper()
	var n int
	if err := orderStack.Postgres.Pool.QueryRow(e.ctx, `SELECT count(*) FROM outbox_events WHERE event_type = $1`,
		eventType).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

func eventTypesOf(rows []outboxRow) []string {
	out := make([]string, 0, len(rows))
	for _, r := range rows {
		out = append(out, r.eventType)
	}
	return out
}

// AC2 (W4-02): a transaction forced to fail after outbox.Add leaves neither the order nor its event; the same
// checkout committed leaves both.
func TestIntegrationOutboxRollbackAfterAddLeavesNeitherOrderNorEvent(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	userID, _ := env.newUser()
	resvID := env.reserve(userID, 2)

	errForced := errors.New("forced failure after outbox.Add")
	var seenInTx int
	env.svc.writeEvent = func(ctx context.Context, tx pgx.Tx, ev outbox.Event) error {
		if err := outbox.Add(ctx, tx, ev); err != nil {
			return err
		}
		// The row exists inside the transaction...
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE id = $1`, ev.ID).Scan(&seenInTx); err != nil {
			return err
		}
		return errForced // ...and the transaction is then rolled back.
	}
	if _, err := env.svc.Checkout(env.ctx, userID, resvID, "key-1"); !errors.Is(err, errForced) {
		t.Fatalf("checkout err = %v, want the forced failure", err)
	}
	if seenInTx != 1 {
		t.Fatalf("event visible inside the transaction: %d, want 1", seenInTx)
	}
	var orders, events int
	if err := orderStack.Postgres.Pool.QueryRow(env.ctx, `SELECT
		(SELECT count(*) FROM orders WHERE reservation_id = $1), (SELECT count(*) FROM outbox_events)`, resvID).Scan(&orders, &events); err != nil {
		t.Fatal(err)
	}
	if orders != 0 || events != 0 {
		t.Fatalf("after rollback: orders=%d outbox=%d, want 0 and 0", orders, events)
	}
	if env.gw.calls.Load() != 0 {
		t.Fatal("no payment intent may be requested for a rolled-back order")
	}

	env.svc.writeEvent = outbox.Add
	res, err := env.svc.Checkout(env.ctx, userID, resvID, "key-1")
	if err != nil {
		t.Fatalf("checkout after restore: %v", err)
	}
	rows := env.outboxRows(res.OrderID)
	if len(rows) != 1 || rows[0].eventType != EventOrderCreated || rows[0].aggregateType != AggregateOrder || rows[0].published {
		t.Fatalf("outbox after commit: %+v", rows)
	}
	var p CreatedEvent
	if err := json.Unmarshal(rows[0].payload, &p); err != nil {
		t.Fatal(err)
	}
	if p.Version != EventVersion || p.OrderID != res.OrderID || p.UserID != userID || p.ReservationID != resvID ||
		p.AmountIDR != 2*env.priceIDR || len(p.Items) != 1 || p.Items[0].CategoryID != env.catID ||
		p.Items[0].EventID != env.eventID || p.Items[0].Qty != 2 {
		t.Fatalf("order.created payload %+v", p)
	}
}

// AC1 (W4-02): a PAID order has exactly one order.paid row, whatever the gateway sends: the same event five
// times, and ten different PAID events in parallel.
func TestIntegrationPaidOrderHasExactlyOneOrderPaidEvent(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(2)

	ev := o.event(PaymentEventPaid)
	for range 5 {
		decodeWebhookAnswer(t, env.sendEvent(ev))
	}
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := env.sendEvent(o.event(PaymentEventPaid)); r.status != http.StatusOK {
				t.Errorf("parallel webhook: %d %s", r.status, r.body)
			}
		}()
	}
	wg.Wait()

	if status, _, _ := env.orderRow(o.orderID); status != string(StatusPaid) {
		t.Fatalf("order status %s", status)
	}
	rows := env.outboxRows(o.orderID)
	types := eventTypesOf(rows)
	if len(rows) != 2 || types[0] != EventOrderCreated || types[1] != EventOrderPaid {
		t.Fatalf("outbox rows %v, want [order.created order.paid]", types)
	}
	if n := env.outboxCount(EventOrderPaid); n != 1 {
		t.Fatalf("order.paid rows %d, want 1", n)
	}

	var p PaidEvent
	if err := json.Unmarshal(rows[1].payload, &p); err != nil {
		t.Fatal(err)
	}
	wantEmail := o.userID.String() + "@checkout.test"
	if p.Version != EventVersion || p.OrderID != o.orderID || p.UserID != o.userID || p.UserEmail != wantEmail ||
		p.AmountIDR != o.amount || p.PaymentRef != o.ref || !p.PaidAt.Equal(*ev.PaidAt) || len(p.Items) != 1 {
		t.Fatalf("order.paid payload %+v", p)
	}
	it := p.Items[0]
	if it.EventID != env.eventID || it.EventName != "Checkout "+env.eventID.String() || it.CategoryID != env.catID ||
		it.CategoryName != "CAT 1" || it.Qty != 2 || it.UnitPriceIDR != env.priceIDR {
		t.Fatalf("order.paid item %+v", it)
	}
}

// order.failed and order.expired are written with their transitions; a payment after expiry
// (PAID_AFTER_EXPIRY, decision C5) writes no order.paid.
func TestIntegrationFailedAndExpiredOrdersWriteTheirEvent(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	failed := env.checkoutPending(1)
	decodeWebhookAnswer(t, env.sendEvent(failed.event(PaymentEventFailed)))
	if types := eventTypesOf(env.outboxRows(failed.orderID)); len(types) != 2 || types[1] != EventOrderFailed {
		t.Fatalf("failed order events %v", types)
	}

	late := env.checkoutPending(1)
	if _, err := orderStack.Postgres.Pool.Exec(env.ctx, `UPDATE orders SET pay_before = now() - interval '1 second' WHERE id = $1`,
		late.orderID); err != nil {
		t.Fatal(err)
	}
	sweeper := NewExpirySweeper(env.repo, orderStack.Postgres.Pool, env.stock, time.Hour, 10, discardLogger())
	if res, err := sweeper.SweepOnce(env.ctx); err != nil || res.ExpiredCount != 1 {
		t.Fatalf("sweep: %+v %v", res, err)
	}
	if a := decodeWebhookAnswer(t, env.sendEvent(late.event(PaymentEventPaid))); a.Outcome != string(OutcomePaidAfterExpiry) {
		t.Fatalf("late payment outcome %s", a.Outcome)
	}
	rows := env.outboxRows(late.orderID)
	types := eventTypesOf(rows)
	if len(rows) != 2 || types[0] != EventOrderCreated || types[1] != EventOrderExpired {
		t.Fatalf("expired order events %v, want [order.created order.expired]", types)
	}
	var p ExpiredEvent
	if err := json.Unmarshal(rows[1].payload, &p); err != nil || p.OrderID != late.orderID || p.UserID != late.userID ||
		p.ReservationID != late.resvID || len(p.Items) != 1 || p.Items[0].Qty != 1 {
		t.Fatalf("order.expired payload %+v %v", p, err)
	}
	if n := env.outboxCount(EventOrderPaid); n != 0 {
		t.Fatalf("order.paid rows %d, want 0", n)
	}
}

// The database itself refuses a second event of one type for one order (uq_outbox_events_order_event), and the
// refusal aborts the whole transaction.
func TestIntegrationOutboxRefusesSecondOrderEventOfSameType(t *testing.T) {
	env := newCheckoutIntegrationEnv(t, 10)
	o := env.checkoutPending(1)
	decodeWebhookAnswer(t, env.sendEvent(o.event(PaymentEventPaid)))
	readVersion := func() int32 {
		var v int32
		if err := orderStack.Postgres.Pool.QueryRow(env.ctx, `SELECT version FROM orders WHERE id = $1`, o.orderID).Scan(&v); err != nil {
			t.Fatal(err)
		}
		return v
	}
	before := readVersion()

	err := postgres.WithTx(env.ctx, orderStack.Postgres.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(env.ctx, `UPDATE orders SET version = version + 1 WHERE id = $1`, o.orderID); err != nil {
			return err
		}
		return outbox.Add(env.ctx, tx, outbox.Event{
			AggregateType: AggregateOrder, AggregateID: o.orderID, Type: EventOrderPaid, Payload: map[string]int{"version": 1},
		})
	})
	if !errors.Is(err, outbox.ErrDuplicateEvent) {
		t.Fatalf("second order.paid: %v, want ErrDuplicateEvent", err)
	}
	version := readVersion()
	if n := env.outboxCount(EventOrderPaid); n != 1 || version != before {
		t.Fatalf("order.paid rows %d, order version %d: the refused transaction must change nothing", n, version)
	}
}
