package order

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/outbox"
)

func eventTypes(evs []outbox.Event) []string {
	out := make([]string, 0, len(evs))
	for _, e := range evs {
		out = append(out, e.Type)
	}
	return out
}

func decodePayload[T any](t *testing.T, ev outbox.Event) T {
	t.Helper()
	b, err := json.Marshal(ev.Payload)
	if err != nil {
		t.Fatal(err)
	}
	var v T
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	return v
}

func TestCheckoutWritesOneOrderCreatedEventInTheTransaction(t *testing.T) {
	f := newCheckoutFixture(t)
	res, err := f.checkout("key-1")
	if err != nil {
		t.Fatal(err)
	}
	evs := f.store.committedEvents()
	if len(evs) != 1 || evs[0].Type != EventOrderCreated || evs[0].AggregateType != AggregateOrder || evs[0].AggregateID != res.OrderID {
		t.Fatalf("events %v, want one order.created for %s", eventTypes(evs), res.OrderID)
	}
	if evs[0].ID == uuid.Nil {
		t.Fatal("event id must be set")
	}
	p := decodePayload[CreatedEvent](t, evs[0])
	resv := f.store.reservation(f.resvID)
	if p.Version != EventVersion || p.OrderID != res.OrderID || p.UserID != f.userID || p.ReservationID != f.resvID ||
		p.AmountIDR != 3*750_000 || !p.PayBefore.Equal(res.PayBefore) || len(p.Items) != 1 {
		t.Fatalf("payload %+v", p)
	}
	if it := p.Items[0]; it.CategoryID != f.catID || it.EventID != resv.EventID || it.Qty != 3 || it.UnitPriceIDR != 750_000 {
		t.Fatalf("item %+v", it)
	}

	// The same key resumes the existing order (payment retry) and must not announce it again.
	if _, err := f.checkout("key-1"); err != nil {
		t.Fatal(err)
	}
	if n := len(f.store.committedEvents()); n != 1 {
		t.Fatalf("resumed checkout wrote events: %d", n)
	}
}

func TestCheckoutEventWriteFailureRollsBackTheOrder(t *testing.T) {
	f := newCheckoutFixture(t)
	f.store.eventErr = errBoom
	if _, err := f.checkout("key-1"); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want the outbox failure", err)
	}
	if f.store.orderCount() != 0 || f.store.reservation(f.resvID).Status != "HELD" || len(f.store.committedEvents()) != 0 {
		t.Fatal("a failed outbox write must roll back the order and the reservation conversion")
	}
	if f.payments.callCount() != 0 {
		t.Fatal("no payment intent may be requested for a rolled-back order")
	}
}

func TestCheckoutFailureAfterEventLeavesNoEvent(t *testing.T) {
	f := newCheckoutFixture(t)
	f.store.createItemErr = errBoom // fails inside the transaction, before the event
	if _, err := f.checkout("key-1"); !errors.Is(err, errBoom) {
		t.Fatal(err)
	}
	if len(f.store.committedEvents()) != 0 {
		t.Fatal("rolled-back checkout left an event")
	}
}

// Which transitions announce what (decision C5): only PENDING_PAYMENT → PAID writes order.paid and only
// PENDING_PAYMENT → FAILED writes order.failed.
func TestPaymentWebhookEventsPerTransition(t *testing.T) {
	cases := []struct {
		from  Status
		event string
		want  []string
	}{
		{StatusPendingPayment, PaymentEventPaid, []string{EventOrderPaid}},
		{StatusPendingPayment, PaymentEventFailed, []string{EventOrderFailed}},
		{StatusExpired, PaymentEventPaid, []string{}},
		{StatusExpired, PaymentEventFailed, []string{}},
		{StatusPaid, PaymentEventPaid, []string{}},
		{StatusPaid, PaymentEventFailed, []string{}},
		{StatusFailed, PaymentEventPaid, []string{}},
		{StatusFailed, PaymentEventFailed, []string{}},
		{StatusPaidAfterExpiry, PaymentEventPaid, []string{}},
	}
	for _, c := range cases {
		t.Run(string(c.from)+"+"+c.event, func(t *testing.T) {
			f := newWebhookFixture(c.from, true)
			ev := f.event(c.event)
			for range 3 { // duplicates are deduplicated before any event is written
				if _, err := f.svc.Process(context.Background(), ev); err != nil {
					t.Fatal(err)
				}
			}
			got := eventTypes(f.store.committedEvents())
			if len(got) != len(c.want) || (len(got) == 1 && got[0] != c.want[0]) {
				t.Fatalf("events %v, want %v", got, c.want)
			}
		})
	}
}

func TestPaymentWebhookQuotaRefundWritesNoEvent(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, true)
	f.repo.sold[f.order.CategoryID] = f.order.Quota
	res, err := f.svc.Process(context.Background(), f.event(PaymentEventPaid))
	if err != nil || res.Outcome != OutcomeRefundRequired {
		t.Fatalf("%+v %v", res, err)
	}
	if n := len(f.store.committedEvents()); n != 0 {
		t.Fatalf("refund-required payment wrote %d events", n)
	}
}

func TestOrderPaidPayloadCarriesWhatConsumersNeed(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, true)
	if _, err := f.svc.Process(context.Background(), f.event(PaymentEventPaid)); err != nil {
		t.Fatal(err)
	}
	evs := f.store.committedEvents()
	if len(evs) != 1 {
		t.Fatalf("events %v", eventTypes(evs))
	}
	p := decodePayload[PaidEvent](t, evs[0])
	if p.Version != EventVersion || p.OrderID != f.order.ID || p.UserEmail != fakeBuyerEmail || p.AmountIDR != f.order.TotalIDR ||
		p.PaymentRef != "pay_1" || !p.PaidAt.Equal(f.now) || len(p.Items) != 1 || p.Items[0].Qty != f.order.Qty ||
		p.Items[0].CategoryID != f.order.CategoryID {
		t.Fatalf("payload %+v", p)
	}
}

func TestPaymentWebhookEventWriteFailureAbortsDelivery(t *testing.T) {
	for _, status := range []string{PaymentEventPaid, PaymentEventFailed} {
		f := newWebhookFixture(StatusPendingPayment, true)
		f.store.eventErr = errBoom
		if _, err := f.svc.Process(context.Background(), f.event(status)); !errors.Is(err, errBoom) {
			t.Fatalf("%s: err = %v, want the outbox failure (500, gateway retries)", status, err)
		}
		if len(f.stock.released) != 0 {
			t.Fatalf("%s: stock released for an aborted transaction", status)
		}
	}
}

func TestExpirySweeperWritesOrderExpiredPerExpiredOrder(t *testing.T) {
	f := newSweeperFixture(t)
	overdue1 := f.addOrder(StatusPendingPayment, f.now.Add(-time.Minute), 1)
	overdue2 := f.addOrder(StatusPendingPayment, f.now.Add(-time.Second), 2)
	f.addOrder(StatusPendingPayment, f.now.Add(time.Minute), 1)
	f.addOrder(StatusPaid, f.now.Add(-time.Hour), 1)

	if _, err := f.sw.SweepOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	evs := f.store.committedEvents()
	got := map[uuid.UUID]string{}
	for _, e := range evs {
		got[e.AggregateID] = e.Type
		p := decodePayload[ExpiredEvent](t, e)
		if p.Version != EventVersion || p.OrderID != e.AggregateID {
			t.Fatalf("payload %+v", p)
		}
	}
	if len(evs) != 2 || got[overdue1.ID] != EventOrderExpired || got[overdue2.ID] != EventOrderExpired {
		t.Fatalf("events %v", got)
	}
	if _, err := f.sw.SweepOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if n := len(f.store.committedEvents()); n != 2 {
		t.Fatalf("second sweep wrote events again: %d", n)
	}
}

func TestExpirySweeperEventWriteFailureExpiresNothing(t *testing.T) {
	f := newSweeperFixture(t)
	o := f.addOrder(StatusPendingPayment, f.now.Add(-time.Minute), 1)
	f.store.eventErr = errBoom
	if _, err := f.sw.SweepOnce(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v", err)
	}
	if f.store.orders[o.ID].Status != StatusPendingPayment || len(f.stock.released) != 0 {
		t.Fatal("a failed outbox write must roll back the expiry and release nothing")
	}
}

func TestSnapshotEventBuildersRefuseTheWrongState(t *testing.T) {
	ref, now := "pay_1", time.Now()
	paid := Snapshot{OrderID: uuid.New(), Status: StatusPaid, PaymentRef: &ref, PaidAt: &now}
	if _, err := newOrderPaidEvent(paid); err != nil {
		t.Fatal(err)
	}
	for name, build := range map[string]func(Snapshot) (outbox.Event, error){
		"paid": newOrderPaidEvent, "failed": newOrderFailedEvent, "expired": newOrderExpiredEvent,
	} {
		if _, err := build(Snapshot{OrderID: uuid.New(), Status: StatusPendingPayment}); err == nil {
			t.Errorf("%s event built for a PENDING_PAYMENT order", name)
		}
	}
	noRef := paid
	noRef.PaymentRef = nil
	if _, err := newOrderPaidEvent(noRef); err == nil {
		t.Fatal("order.paid without payment_ref")
	}
	failed, err := newOrderFailedEvent(Snapshot{OrderID: uuid.New(), Status: StatusFailed})
	if err != nil || decodePayload[FailedEvent](t, failed).PaymentRef != "" {
		t.Fatalf("failed event without ref: %v", err)
	}
}
