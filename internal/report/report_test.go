package report

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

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
	return mq.Delivery{MessageID: id, Type: typ, Body: body}
}

func paid(items ...order.EventItem) order.PaidEvent {
	return order.PaidEvent{Version: order.EventVersion, OrderID: uuid.New(), UserID: uuid.New(), UserEmail: "b@example.com",
		Items: items, PaymentRef: "pay", PaidAt: time.Now().UTC()}
}

// Contract with the producer, and per-(event, category) aggregation: an order counts once per category.
func TestDecodePaidAndSales(t *testing.T) {
	ev1, cat1, cat2 := uuid.New(), uuid.New(), uuid.New()
	p := paid(
		order.EventItem{EventID: ev1, CategoryID: cat1, Qty: 2, UnitPriceIDR: 100_000},
		order.EventItem{EventID: ev1, CategoryID: cat1, Qty: 1, UnitPriceIDR: 100_000},
		order.EventItem{EventID: ev1, CategoryID: cat2, Qty: 3, UnitPriceIDR: 50_000},
	)
	id := uuid.NewString()
	ev, err := decodePaid(delivery(t, id, order.EventOrderPaid, p))
	if err != nil {
		t.Fatal(err)
	}
	s := ev.sales()
	if len(s) != 2 || s[saleKey{ev1, cat1}] != (sale{3, 300_000}) || s[saleKey{ev1, cat2}] != (sale{3, 150_000}) {
		t.Fatalf("sales %+v", s)
	}
}

func TestDecodePaidRejectsBadMessages(t *testing.T) {
	ok := order.EventItem{EventID: uuid.New(), CategoryID: uuid.New(), Qty: 1, UnitPriceIDR: 1}
	id := uuid.NewString()
	item := func(f func(*order.EventItem)) order.PaidEvent {
		it := ok
		f(&it)
		return paid(it)
	}
	cases := map[string]mq.Delivery{
		"not json":       {MessageID: id, Body: []byte("x")},
		"id mismatch":    func() mq.Delivery { d := delivery(t, id, "order.paid", paid(ok)); d.MessageID = "y"; return d }(),
		"wrong type":     delivery(t, id, "order.expired", paid(ok)),
		"no items":       delivery(t, id, "order.paid", paid()),
		"version 2":      func() mq.Delivery { p := paid(ok); p.Version = 2; return delivery(t, id, "order.paid", p) }(),
		"zero qty":       delivery(t, id, "order.paid", item(func(i *order.EventItem) { i.Qty = 0 })),
		"huge qty":       delivery(t, id, "order.paid", item(func(i *order.EventItem) { i.Qty = 101 })),
		"negative price": delivery(t, id, "order.paid", item(func(i *order.EventItem) { i.UnitPriceIDR = -1 })),
		"overflow price": delivery(t, id, "order.paid", item(func(i *order.EventItem) { i.UnitPriceIDR = math.MaxInt64 })),
		"no category":    delivery(t, id, "order.paid", item(func(i *order.EventItem) { i.CategoryID = uuid.Nil })),
	}
	for name, d := range cases {
		t.Run(name, func(t *testing.T) {
			if _, err := decodePaid(d); !errors.Is(err, ErrInvalidMessage) {
				t.Fatalf("err = %v", err)
			}
		})
	}
}

type fakeSummarizer struct {
	s   EventSummary
	err error
}

func (f fakeSummarizer) EventSummary(context.Context, uuid.UUID) (EventSummary, error) {
	return f.s, f.err
}

func get(t *testing.T, f fakeSummarizer, path string) *httptest.ResponseRecorder {
	t.Helper()
	r := chi.NewRouter()
	NewHandler(f, slog.New(slog.NewTextHandler(io.Discard, nil))).RegisterRoutes(r, nil, nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestSummaryHandler(t *testing.T) {
	evID := uuid.New()
	now := time.Now().UTC()
	f := fakeSummarizer{s: EventSummary{EventID: evID, EventName: "Konser", TicketsSold: 5, RevenueIDR: 500, Categories: []CategorySummary{
		{CategoryID: uuid.New(), CategoryName: "VIP", TicketsSold: 5, RevenueIDR: 500, OrdersCount: 2, UpdatedAt: &now},
		{CategoryID: uuid.New(), CategoryName: "CAT 2"},
	}}}
	rec := get(t, f, "/v1/admin/events/"+evID.String()+"/summary")
	var body summaryResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusOK {
		t.Fatalf("%d %s %v", rec.Code, rec.Body, err)
	}
	if body.TicketsSold != 5 || len(body.Categories) != 2 || body.Categories[0].OrdersCount != 2 || body.Categories[1].UpdatedAt != nil {
		t.Fatalf("body %s", rec.Body)
	}
	for _, c := range []struct {
		path   string
		err    error
		status int
	}{
		{"/v1/admin/events/nope/summary", nil, http.StatusBadRequest},
		{"/v1/admin/events/" + uuid.NewString() + "/summary", ErrEventNotFound, http.StatusNotFound},
		{"/v1/admin/events/" + uuid.NewString() + "/summary", errors.New("db"), http.StatusInternalServerError},
	} {
		if rec := get(t, fakeSummarizer{err: c.err}, c.path); rec.Code != c.status {
			t.Errorf("%s: %d, want %d", c.path, rec.Code, c.status)
		}
	}
}
