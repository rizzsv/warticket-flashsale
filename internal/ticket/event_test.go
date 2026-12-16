package ticket

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

func paidPayload() order.PaidEvent {
	return order.PaidEvent{
		Version: order.EventVersion, OrderID: uuid.New(), UserID: uuid.New(), UserEmail: "buyer@example.com",
		Items: []order.EventItem{{EventID: uuid.New(), EventName: "Konser", CategoryID: uuid.New(), CategoryName: "VIP", Qty: 2,
			UnitPriceIDR: 100_000}},
		AmountIDR: 200_000, PaymentRef: "pay_1", PaidAt: time.Now().UTC(),
	}
}

func delivery(t *testing.T, id, typ string, payload any) mq.Delivery {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(mq.Envelope{ID: id, Type: typ, OccurredAt: time.Now().UTC(), Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	return mq.Delivery{MessageID: id, Type: typ, RoutingKey: typ, Body: body}
}

// Contract: the producer's order.PaidEvent, wrapped by the relay's envelope, decodes into the consumer's view.
func TestDecodePaidReadsTheProducersEvent(t *testing.T) {
	p := paidPayload()
	id := uuid.NewString()
	ev, err := decodePaid(delivery(t, id, order.EventOrderPaid, p))
	if err != nil {
		t.Fatal(err)
	}
	it := ev.Items[0]
	if ev.OrderID != p.OrderID || ev.UserID != p.UserID || ev.UserEmail != p.UserEmail || ev.ticketCount() != 2 ||
		it.EventID != p.Items[0].EventID || it.CategoryID != p.Items[0].CategoryID || it.EventName != "Konser" ||
		it.CategoryName != "VIP" {
		t.Fatalf("decoded %+v from %+v", ev, p)
	}
}

func TestDecodePaidRejectsBadMessages(t *testing.T) {
	id := uuid.NewString()
	mut := func(f func(*order.PaidEvent)) order.PaidEvent {
		p := paidPayload()
		f(&p)
		return p
	}
	cases := map[string]mq.Delivery{
		"not json":         {MessageID: id, Body: []byte("{")},
		"no message id":    func() mq.Delivery { d := delivery(t, id, "order.paid", paidPayload()); d.MessageID = ""; return d }(),
		"id mismatch":      func() mq.Delivery { d := delivery(t, id, "order.paid", paidPayload()); d.MessageID = "other"; return d }(),
		"wrong type":       delivery(t, id, "order.failed", paidPayload()),
		"payload array":    delivery(t, id, "order.paid", []int{1}),
		"version 2":        delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.Version = 2 })),
		"no order id":      delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.OrderID = uuid.Nil })),
		"bad email":        delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.UserEmail = "nope" })),
		"no items":         delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.Items = nil })),
		"zero qty":         delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.Items[0].Qty = 0 })),
		"no category":      delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.Items[0].CategoryID = uuid.Nil })),
		"too many tickets": delivery(t, id, "order.paid", mut(func(p *order.PaidEvent) { p.Items[0].Qty = 101 })),
	}
	for name, d := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := decodePaid(d); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("err = %v, want ErrInvalidMessage", err)
			}
		})
	}
}

func TestTruncateKeepsValidUTF8(t *testing.T) {
	if got := truncate(strings.Repeat("é", 400)); len(got) > maxLastErrorLen || !strings.HasSuffix(got, "é") {
		t.Fatalf("len %d", len(got))
	}
}
