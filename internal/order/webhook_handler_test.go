package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

const webhookHMACFixture = "unit-test-webhook-hmac-fixture-0123456789"

type fakeProcessor struct {
	calls []PaymentEvent
	res   WebhookResult
	err   error
}

func (p *fakeProcessor) Process(_ context.Context, ev PaymentEvent) (WebhookResult, error) {
	p.calls = append(p.calls, ev)
	if p.err != nil {
		return WebhookResult{}, p.err
	}
	if err := ev.Validate(); err != nil {
		return WebhookResult{}, err
	}
	return p.res, nil
}

type webhookHandlerFixture struct {
	proc   *fakeProcessor
	signer *webhooksig.Signer
	router chi.Router
	now    time.Time
}

func newWebhookHandlerFixture(t *testing.T) *webhookHandlerFixture {
	t.Helper()
	signer, err := webhooksig.NewSigner(webhookHMACFixture, webhooksig.DefaultTolerance)
	if err != nil {
		t.Fatal(err)
	}
	proc := &fakeProcessor{res: WebhookResult{Outcome: OutcomePaid}}
	h := NewWebhookHandler(proc, signer, discardLogger())
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	h.now = func() time.Time { return now }
	r := chi.NewRouter()
	h.RegisterRoutes(r)
	return &webhookHandlerFixture{proc: proc, signer: signer, router: r, now: now}
}

type webhookReply struct {
	code int
	body string
}

func (f *webhookHandlerFixture) post(body []byte, signedAt time.Time, edit func(http.Header)) webhookReply {
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/payment", bytes.NewReader(body))
	ts, sig := f.signer.Sign(signedAt, body)
	req.Header.Set(webhooksig.HeaderTimestamp, ts)
	req.Header.Set(webhooksig.HeaderSignature, sig)
	if edit != nil {
		edit(req.Header)
	}
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	return webhookReply{code: rec.Code, body: rec.Body.String()}
}

func validEventJSON(t *testing.T) []byte {
	t.Helper()
	b, err := json.Marshal(PaymentEvent{EventID: "evt_1", PaymentRef: "pay_1", OrderID: uuid.New(),
		Status: PaymentEventPaid, AmountIDR: 100})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestWebhookHandlerRejectsUnsignedRequests(t *testing.T) {
	f := newWebhookHandlerFixture(t)
	body := validEventJSON(t)
	cases := map[string]webhookReply{
		"missing headers": f.post(body, f.now, func(h http.Header) { h.Del(webhooksig.HeaderSignature) }),
		"malformed":       f.post(body, f.now, func(h http.Header) { h.Set(webhooksig.HeaderSignature, "zz") }),
		"bad signature": f.post(body, f.now, func(h http.Header) {
			h.Set(webhooksig.HeaderSignature, strings.Repeat("0", 64))
		}),
		"stale":  f.post(body, f.now.Add(-5*time.Minute-time.Second), nil),
		"future": f.post(body, f.now.Add(5*time.Minute+time.Second), nil),
	}
	for name, r := range cases {
		if r.code != http.StatusUnauthorized || !strings.Contains(r.body, "INVALID_SIGNATURE") {
			t.Errorf("%s: %d %s", name, r.code, r.body)
		}
		// The response never says why: no hint for forging.
		for _, leak := range []string{"stale", "expected", "hmac", "timestamp"} {
			if strings.Contains(strings.ToLower(r.body), leak) {
				t.Errorf("%s: response leaks %q: %s", name, leak, r.body)
			}
		}
	}
	if len(f.proc.calls) != 0 {
		t.Fatalf("processor called %d times for rejected requests", len(f.proc.calls))
	}
	// Exactly at the tolerance edge is still accepted.
	if r := f.post(body, f.now.Add(-5*time.Minute), nil); r.code != http.StatusOK {
		t.Fatalf("edge of tolerance: %d %s", r.code, r.body)
	}
}

func TestWebhookHandlerResponses(t *testing.T) {
	f := newWebhookHandlerFixture(t)
	body := validEventJSON(t)

	r := f.post(body, f.now, nil)
	if r.code != http.StatusOK || !strings.Contains(r.body, `"status":"processed"`) || !strings.Contains(r.body, `"outcome":"PAID"`) ||
		!strings.Contains(r.body, `"event_id":"evt_1"`) {
		t.Fatalf("processed: %d %s", r.code, r.body)
	}

	f.proc.res = WebhookResult{Duplicate: true}
	if r := f.post(body, f.now, nil); r.code != http.StatusOK || !strings.Contains(r.body, `"status":"duplicate"`) || strings.Contains(r.body, "outcome") {
		t.Fatalf("duplicate: %d %s", r.code, r.body)
	}

	f.proc.res = WebhookResult{Outcome: OutcomeMismatch}
	if r := f.post(body, f.now, nil); r.code != http.StatusOK || !strings.Contains(r.body, `"outcome":"MISMATCH"`) {
		t.Fatalf("mismatch still 200 so the gateway stops retrying: %d %s", r.code, r.body)
	}

	f.proc.err = fmt.Errorf("db down: %w", errBoom)
	r = f.post(body, f.now, nil)
	if r.code != http.StatusInternalServerError || strings.Contains(r.body, "db down") {
		t.Fatalf("internal error must be 500 without details: %d %s", r.code, r.body)
	}
}

func TestWebhookHandlerRejectsInvalidPayloads(t *testing.T) {
	f := newWebhookHandlerFixture(t)
	for name, body := range map[string]string{
		"not json":      `{"event_id":`,
		"wrong type":    `{"event_id":1}`,
		"missing field": `{"event_id":"e"}`,
		"bad status":    fmt.Sprintf(`{"event_id":"e","payment_ref":"p","order_id":%q,"status":"X","amount":1}`, uuid.NewString()),
	} {
		if r := f.post([]byte(body), f.now, nil); r.code != http.StatusBadRequest || !strings.Contains(r.body, "INVALID_PAYLOAD") {
			t.Errorf("%s: %d %s", name, r.code, r.body)
		}
	}
}

func TestWebhookHandlerBodyLimit(t *testing.T) {
	f := newWebhookHandlerFixture(t)
	big := bytes.Repeat([]byte("a"), maxWebhookBodyBytes+1)
	if r := f.post(big, f.now, nil); r.code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body: %d %s", r.code, r.body)
	}
	if len(f.proc.calls) != 0 {
		t.Fatal("oversized body reached the processor")
	}
}

type failingBody struct{}

func (failingBody) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func TestWebhookHandlerUnreadableBody(t *testing.T) {
	f := newWebhookHandlerFixture(t)
	req := httptest.NewRequest(http.MethodPost, "/v1/webhooks/payment", failingBody{})
	rec := httptest.NewRecorder()
	f.router.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("unreadable body: %d", rec.Code)
	}
}

func TestSignatureFailureCategories(t *testing.T) {
	for err, want := range map[error]string{
		webhooksig.ErrMissingHeader: "missing_header",
		webhooksig.ErrMalformed:     "malformed_header",
		webhooksig.ErrStale:         "stale_timestamp",
		webhooksig.ErrBadSignature:  "bad_signature",
		errBoom:                     "unknown",
	} {
		if got := signatureFailure(fmt.Errorf("wrapped: %w", err)); got != want {
			t.Errorf("%v → %s, want %s", err, got, want)
		}
	}
}
