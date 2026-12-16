package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"

	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

type fakeBroker struct {
	peeked, replayed     []string // queues
	limits               []int
	exchange, routingKey string
	deliveries           []mq.Delivery
	depth                int
	result               mq.ReplayResult
	err                  error
}

func (f *fakeBroker) Peek(_ context.Context, queue string, limit int) ([]mq.Delivery, int, error) {
	f.peeked, f.limits = append(f.peeked, queue), append(f.limits, limit)
	return f.deliveries, f.depth, f.err
}

func (f *fakeBroker) Replay(_ context.Context, from, exchange, routingKey string, limit int) (mq.ReplayResult, error) {
	f.replayed, f.limits = append(f.replayed, from), append(f.limits, limit)
	f.exchange, f.routingKey = exchange, routingKey
	return f.result, f.err
}

func serve(b Broker, method, path string) *httptest.ResponseRecorder {
	r := chi.NewRouter()
	NewHandler(b, slog.New(slog.NewTextHandler(io.Discard, nil))).RegisterRoutes(r)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(method, path, nil))
	return rec
}

func TestPeekShowsWhyEachMessageFailed(t *testing.T) {
	b := &fakeBroker{depth: 3, deliveries: []mq.Delivery{
		{MessageID: "m1", Type: "order.paid", Body: []byte(`{"id":"m1"}`), Headers: map[string]any{
			mq.HeaderRetryCount: int64(3), mq.HeaderDeadLetterReason: mq.ReasonRetriesExhausted,
			mq.HeaderLastError: "smtp: connection refused", mq.HeaderDeadLetteredAt: "2026-12-17T01:00:00Z", mq.HeaderReplayCount: int64(1)}},
		{MessageID: "m2", Type: "order.paid", Body: []byte("{not json \xff"), Headers: map[string]any{
			mq.HeaderDeadLetterReason: mq.ReasonPermanent}},
		{MessageID: "m3", Type: "order.paid", Body: []byte(strings.Repeat("x", 5000)), Headers: map[string]any{
			"x-first-death-reason": "rejected"}},
	}}
	rec := serve(b, http.MethodGet, "/v1/admin/dlq/order.paid.ticket?limit=5")
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if b.peeked[0] != "order.paid.ticket.dlq" || b.limits[0] != 5 {
		t.Fatalf("peeked %v limit %v", b.peeked, b.limits)
	}
	var body peekResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	m1, m2, m3 := body.Messages[0], body.Messages[1], body.Messages[2]
	if body.Queue != "order.paid.ticket" || body.DeadLetterQueue != "order.paid.ticket.dlq" || body.Depth != 3 || len(body.Messages) != 3 {
		t.Fatalf("body %+v", body)
	}
	if m1.RetryCount != 3 || m1.ReplayCount != 1 || m1.Reason != mq.ReasonRetriesExhausted || m1.LastError != "smtp: connection refused" ||
		m1.DeadLetteredAt == "" || string(m1.Body) != `{"id":"m1"}` || m1.BodyText != "" {
		t.Fatalf("m1 %+v", m1)
	}
	if m2.Body != nil || !strings.HasPrefix(m2.BodyText, "{not json ") || m2.Reason != mq.ReasonPermanent {
		t.Fatalf("m2 %+v", m2)
	}
	if len(m3.BodyText) != maxBodyText || m3.Reason != "rejected" {
		t.Fatalf("m3 body %d bytes, reason %q", len(m3.BodyText), m3.Reason)
	}
}

func TestReplayMovesBackToTheOriginalQueueOnly(t *testing.T) {
	b := &fakeBroker{result: mq.ReplayResult{ID: "run-1", Replayed: 2, Remaining: 1}}
	rec := serve(b, http.MethodPost, "/v1/admin/dlq/order.paid.report/replay")
	if rec.Code != http.StatusOK {
		t.Fatalf("%d %s", rec.Code, rec.Body)
	}
	if b.replayed[0] != "order.paid.report.dlq" || b.exchange != messaging.ExchangeOrders ||
		b.routingKey != "requeue.order.paid.report" || b.limits[0] != DefaultReplayLimit {
		t.Fatalf("replay from %v to %s/%s limit %v", b.replayed, b.exchange, b.routingKey, b.limits)
	}
	var body replayResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body != (replayResponse{Queue: "order.paid.report", ReplayID: "run-1", Replayed: 2, Remaining: 1}) {
		t.Fatalf("body %s %v", rec.Body, err)
	}
}

func TestDLQErrors(t *testing.T) {
	cases := []struct {
		name   string
		broker Broker
		method string
		path   string
		status int
		code   string
	}{
		{"unknown queue", &fakeBroker{}, http.MethodGet, "/v1/admin/dlq/order.paid.ticket.dlq", 404, "UNKNOWN_QUEUE"},
		{"arbitrary queue", &fakeBroker{}, http.MethodPost, "/v1/admin/dlq/other/replay", 404, "UNKNOWN_QUEUE"},
		{"limit zero", &fakeBroker{}, http.MethodGet, "/v1/admin/dlq/order.paid.ticket?limit=0", 400, "INVALID_LIMIT"},
		{"limit above max", &fakeBroker{}, http.MethodGet, "/v1/admin/dlq/order.paid.ticket?limit=101", 400, "INVALID_LIMIT"},
		{"replay limit above max", &fakeBroker{}, http.MethodPost, "/v1/admin/dlq/order.paid.ticket/replay?limit=1001", 400, "INVALID_LIMIT"},
		{"limit not a number", &fakeBroker{}, http.MethodGet, "/v1/admin/dlq/order.paid.ticket?limit=all", 400, "INVALID_LIMIT"},
		{"no broker", nil, http.MethodGet, "/v1/admin/dlq/order.paid.ticket", 503, "BROKER_UNAVAILABLE"},
		{"broker unreachable", &fakeBroker{err: context.DeadlineExceeded}, http.MethodGet, "/v1/admin/dlq/order.paid.ticket", 503, "BROKER_UNAVAILABLE"},
		{"broker error", &fakeBroker{err: errors.New("channel closed")}, http.MethodPost, "/v1/admin/dlq/order.paid.ticket/replay", 500, "INTERNAL_ERROR"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := serve(c.broker, c.method, c.path)
			if rec.Code != c.status || !strings.Contains(rec.Body.String(), c.code) {
				t.Fatalf("%d %s, want %d %s", rec.Code, rec.Body, c.status, c.code)
			}
			if strings.Contains(rec.Body.String(), "channel closed") {
				t.Fatal("internal error leaked")
			}
		})
	}
}
