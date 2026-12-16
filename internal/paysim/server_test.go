package paysim

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

const (
	hmacFixture = "paysim-test-secret-0123456789abcdef"
	// waitLimit bounds every wait for a webhook; it is a failure deadline, not a synchronisation sleep.
	waitLimit = 5 * time.Second
)

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// fixedRandom returns its values in order and then repeats the last one.
type fixedRandom struct {
	mu   sync.Mutex
	vals []float64
}

func (f *fixedRandom) Float64() float64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	v := f.vals[0]
	if len(f.vals) > 1 {
		f.vals = f.vals[1:]
	}
	return v
}

type delivery struct {
	header http.Header
	body   []byte
	at     time.Time
}

// receiver is the API stand-in: it records every webhook and answers with the scripted status codes.
type receiver struct {
	srv        *httptest.Server
	deliveries chan delivery
	mu         sync.Mutex
	statuses   []int // answered in order, then 200
}

func newReceiver(t *testing.T, statuses ...int) *receiver {
	t.Helper()
	rc := &receiver{deliveries: make(chan delivery, 64), statuses: statuses}
	rc.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		rc.mu.Lock()
		status := http.StatusOK
		if len(rc.statuses) > 0 {
			status, rc.statuses = rc.statuses[0], rc.statuses[1:]
		}
		rc.mu.Unlock()
		rc.deliveries <- delivery{header: r.Header.Clone(), body: body, at: time.Now()}
		w.WriteHeader(status)
	}))
	t.Cleanup(rc.srv.Close)
	return rc
}

func (rc *receiver) next(t *testing.T) delivery {
	t.Helper()
	select {
	case d := <-rc.deliveries:
		return d
	case <-time.After(waitLimit):
		t.Fatal("no webhook delivered")
		return delivery{}
	}
}

// expectNone asserts that no further webhook arrives within window (used after all expected ones arrived
// and the dispatcher has been shut down, so nothing can still be pending).
func (rc *receiver) expectNone(t *testing.T) {
	t.Helper()
	select {
	case d := <-rc.deliveries:
		t.Fatalf("unexpected extra webhook: %s", d.body)
	default:
	}
}

type simEnv struct {
	t          *testing.T
	store      *IntentStore
	dispatcher *Dispatcher
	signer     *webhooksig.Signer
	api        *httptest.Server
	rc         *receiver
}

func newSimEnv(t *testing.T, chaos Chaos, random Random, receiverStatuses ...int) *simEnv {
	t.Helper()
	signer, err := webhooksig.NewSigner(hmacFixture, 0)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDispatcher(DispatcherConfig{Timeout: time.Second, MaxAttempts: 3, BackoffBase: 5 * time.Millisecond}, signer, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	store := NewIntentStore()
	env := &simEnv{t: t, store: store, dispatcher: d, signer: signer, rc: newReceiver(t, receiverStatuses...)}
	env.api = httptest.NewServer(NewServer(store, d, chaos, random, discardLogger()).Handler())
	t.Cleanup(env.api.Close)
	return env
}

// shutdown waits for every scheduled delivery to finish.
func (e *simEnv) shutdown() {
	e.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	if err := e.dispatcher.Shutdown(ctx); err != nil {
		e.t.Fatalf("dispatcher shutdown: %v", err)
	}
}

// result is a fully read HTTP answer (the body is already closed).
type result struct {
	StatusCode int
	Header     http.Header
}

func (e *simEnv) do(method, path, key string, body any) (result, []byte) {
	e.t.Helper()
	var buf bytes.Buffer
	if body != nil {
		if err := json.NewEncoder(&buf).Encode(body); err != nil {
			e.t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, e.api.URL+path, &buf)
	if err != nil {
		e.t.Fatal(err)
	}
	if key != "" {
		req.Header.Set(HeaderIdempotencyKey, key)
	}
	resp, err := e.api.Client().Do(req)
	if err != nil {
		e.t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			e.t.Errorf("close body: %v", err)
		}
	}()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return result{StatusCode: resp.StatusCode, Header: resp.Header}, out
}

func (e *simEnv) createIntent(key string, orderID uuid.UUID) intentResponse {
	e.t.Helper()
	resp, body := e.do(http.MethodPost, "/intents", key, map[string]any{
		"order_id": orderID, "amount": 1_500_000, "callback_url": e.rc.srv.URL + "/v1/webhooks/payment",
	})
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		e.t.Fatalf("create intent: %d %s", resp.StatusCode, body)
	}
	var out intentResponse
	if err := json.Unmarshal(body, &out); err != nil {
		e.t.Fatal(err)
	}
	return out
}

func decodeEvent(t *testing.T, body []byte) Event {
	t.Helper()
	var ev Event
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&ev); err != nil {
		t.Fatalf("decode webhook %s: %v", body, err)
	}
	return ev
}

// AC1: intent -> pay -> webhook delivered with a valid signature over the exact body bytes.
func TestIntentPayDeliversSignedWebhook(t *testing.T) {
	env := newSimEnv(t, Chaos{}, &fixedRandom{vals: []float64{0.99}})
	orderID := uuid.New()
	intent := env.createIntent(uuid.NewString(), orderID)

	resp, body := env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("pay: %d %s", resp.StatusCode, body)
	}
	var pay payResponse
	if err := json.Unmarshal(body, &pay); err != nil {
		t.Fatal(err)
	}

	d := env.rc.next(t)
	env.shutdown()
	env.rc.expectNone(t)

	ts, sig := d.header.Get(webhooksig.HeaderTimestamp), d.header.Get(webhooksig.HeaderSignature)
	if err := env.signer.Verify(ts, sig, d.body, time.Now()); err != nil {
		t.Fatalf("webhook signature does not verify: %v", err)
	}
	if ct := d.header.Get("Content-Type"); ct != "application/json" {
		t.Fatalf("content type %q", ct)
	}
	ev := decodeEvent(t, d.body)
	if ev.EventID != pay.EventID || ev.PaymentRef != intent.PaymentRef || ev.OrderID != orderID ||
		ev.Status != EventPaid || ev.AmountIDR != 1_500_000 || ev.PaidAt == nil {
		t.Fatalf("unexpected webhook %+v (pay answer %+v)", ev, pay)
	}
	if _, err := uuid.Parse(ev.EventID); err != nil {
		t.Fatalf("event_id must be a UUID: %q", ev.EventID)
	}
	if got, err := env.store.Get(intent.PaymentRef); err != nil || got.Status != IntentPaid {
		t.Fatalf("intent status %s (%v)", got.Status, err)
	}
}

func TestPayFailedSendsFailedWebhookWithoutPaidAt(t *testing.T) {
	env := newSimEnv(t, Chaos{}, &fixedRandom{vals: []float64{0.99}})
	intent := env.createIntent(uuid.NewString(), uuid.New())
	if resp, body := env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=failed", "", nil); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("pay: %d %s", resp.StatusCode, body)
	}
	ev := decodeEvent(t, env.rc.next(t).body)
	env.shutdown()
	if ev.Status != EventFailed || ev.PaidAt != nil {
		t.Fatalf("failed webhook %+v", ev)
	}
	if !bytes.Contains(mustMarshal(t, ev), []byte(`"paid_at":null`)) {
		t.Fatal("paid_at must be present as null for FAILED")
	}
}

func mustMarshal(t *testing.T, v any) []byte {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// AC2: duplicate mode delivers the same webhook twice, same event_id and identical bytes.
func TestDuplicateModeDeliversSameEventTwice(t *testing.T) {
	env := newSimEnv(t, Chaos{DuplicateRate: 1}, &fixedRandom{vals: []float64{0.5}})
	intent := env.createIntent(uuid.NewString(), uuid.New())
	if resp, body := env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("pay: %d %s", resp.StatusCode, body)
	}
	first, second := env.rc.next(t), env.rc.next(t)
	env.shutdown()
	env.rc.expectNone(t)
	if !bytes.Equal(first.body, second.body) {
		t.Fatalf("duplicate bodies differ:\n%s\n%s", first.body, second.body)
	}
	if decodeEvent(t, first.body).EventID != decodeEvent(t, second.body).EventID {
		t.Fatal("duplicates must share event_id")
	}
	for i, d := range []delivery{first, second} {
		if err := env.signer.Verify(d.header.Get(webhooksig.HeaderTimestamp), d.header.Get(webhooksig.HeaderSignature), d.body, time.Now()); err != nil {
			t.Fatalf("copy %d signature: %v", i, err)
		}
	}
}

func TestDuplicateRateZeroDeliversOnce(t *testing.T) {
	env := newSimEnv(t, Chaos{DuplicateRate: 0}, &fixedRandom{vals: []float64{0}})
	intent := env.createIntent(uuid.NewString(), uuid.New())
	env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil)
	env.rc.next(t)
	env.shutdown()
	env.rc.expectNone(t)
}

// Step 6: non-2xx answers are retried with backoff; every attempt carries the same body and a valid
// signature computed at send time.
func TestWebhookIsRetriedUntilAccepted(t *testing.T) {
	env := newSimEnv(t, Chaos{}, &fixedRandom{vals: []float64{0.99}}, http.StatusInternalServerError, http.StatusServiceUnavailable)
	intent := env.createIntent(uuid.NewString(), uuid.New())
	env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil)
	attempts := []delivery{env.rc.next(t), env.rc.next(t), env.rc.next(t)}
	env.shutdown()
	env.rc.expectNone(t)
	for i, a := range attempts {
		if !bytes.Equal(a.body, attempts[0].body) {
			t.Fatalf("attempt %d body changed", i+1)
		}
		if err := env.signer.Verify(a.header.Get(webhooksig.HeaderTimestamp), a.header.Get(webhooksig.HeaderSignature), a.body, time.Now()); err != nil {
			t.Fatalf("attempt %d signature: %v", i+1, err)
		}
	}
	if gap1, gap2 := attempts[1].at.Sub(attempts[0].at), attempts[2].at.Sub(attempts[1].at); gap1 < 5*time.Millisecond || gap2 < 10*time.Millisecond {
		t.Fatalf("backoff not applied: gaps %v, %v (want >= 5ms, >= 10ms)", gap1, gap2)
	}
}

func TestWebhookGivesUpAfterMaxAttempts(t *testing.T) {
	env := newSimEnv(t, Chaos{}, &fixedRandom{vals: []float64{0.99}},
		http.StatusBadGateway, http.StatusBadGateway, http.StatusBadGateway, http.StatusBadGateway)
	intent := env.createIntent(uuid.NewString(), uuid.New())
	env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil)
	for range 3 { // MaxAttempts in newSimEnv
		env.rc.next(t)
	}
	env.shutdown()
	env.rc.expectNone(t)
}

func TestAutoPayAndFailRate(t *testing.T) {
	cases := []struct {
		name       string
		failRate   float64
		random     float64
		wantStatus string
	}{
		{"auto-pay succeeds above fail rate", 0.3, 0.5, EventPaid},
		{"auto-pay fails below fail rate", 0.3, 0.1, EventFailed},
		{"fail rate 1 always fails", 1, 0.999, EventFailed},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			env := newSimEnv(t, Chaos{AutoPay: true, FailRate: c.failRate}, &fixedRandom{vals: []float64{c.random}})
			intent := env.createIntent(uuid.NewString(), uuid.New())
			if string(intent.Status) != c.wantStatus {
				t.Fatalf("auto-paid intent status %s, want %s", intent.Status, c.wantStatus)
			}
			ev := decodeEvent(t, env.rc.next(t).body)
			env.shutdown()
			if ev.Status != c.wantStatus || ev.PaymentRef != intent.PaymentRef {
				t.Fatalf("webhook %+v", ev)
			}
		})
	}
}

// Without ?result, FAIL_RATE decides; with it, the explicit result wins.
func TestPayWithoutResultUsesFailRate(t *testing.T) {
	env := newSimEnv(t, Chaos{FailRate: 0.5}, &fixedRandom{vals: []float64{0.2}})
	intent := env.createIntent(uuid.NewString(), uuid.New())
	env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay", "", nil)
	ev := decodeEvent(t, env.rc.next(t).body)
	env.shutdown()
	if ev.Status != EventFailed {
		t.Fatalf("status %s, want FAILED from FAIL_RATE", ev.Status)
	}
}

func TestWebhookWaitsRandomFractionOfDelayMax(t *testing.T) {
	env := newSimEnv(t, Chaos{DelayMax: 200 * time.Millisecond}, &fixedRandom{vals: []float64{0.5}})
	intent := env.createIntent(uuid.NewString(), uuid.New())
	start := time.Now()
	env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil)
	d := env.rc.next(t)
	env.shutdown()
	if elapsed := d.at.Sub(start); elapsed < 100*time.Millisecond {
		t.Fatalf("webhook arrived after %v, want >= 0.5 * DELAY_MAX", elapsed)
	}
}

func TestPayErrors(t *testing.T) {
	env := newSimEnv(t, Chaos{}, &fixedRandom{vals: []float64{0.99}})
	intent := env.createIntent(uuid.NewString(), uuid.New())
	if resp, _ := env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=maybe", "", nil); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("invalid result: %d", resp.StatusCode)
	}
	if resp, _ := env.do(http.MethodPost, "/intents/pay_missing/pay?result=success", "", nil); resp.StatusCode != http.StatusNotFound {
		t.Fatalf("unknown ref: %d", resp.StatusCode)
	}
	if resp, _ := env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=success", "", nil); resp.StatusCode != http.StatusAccepted {
		t.Fatalf("first pay: %d", resp.StatusCode)
	}
	if resp, _ := env.do(http.MethodPost, "/intents/"+intent.PaymentRef+"/pay?result=failed", "", nil); resp.StatusCode != http.StatusConflict {
		t.Fatalf("second pay: %d", resp.StatusCode)
	}
	env.rc.next(t)
	env.shutdown()
	env.rc.expectNone(t) // the rejected second pay sent nothing
}

func TestCreateIntentValidation(t *testing.T) {
	env := newSimEnv(t, Chaos{}, nil)
	valid := func() map[string]any {
		return map[string]any{"order_id": uuid.New(), "amount": 1000, "callback_url": "http://api.test/hook"}
	}
	cases := map[string]func(map[string]any){
		"missing order":     func(m map[string]any) { delete(m, "order_id") },
		"nil order":         func(m map[string]any) { m["order_id"] = uuid.Nil },
		"zero amount":       func(m map[string]any) { m["amount"] = 0 },
		"negative amount":   func(m map[string]any) { m["amount"] = -1 },
		"relative callback": func(m map[string]any) { m["callback_url"] = "/hook" },
		"ftp callback":      func(m map[string]any) { m["callback_url"] = "ftp://api.test/hook" },
		"userinfo callback": func(m map[string]any) { m["callback_url"] = "http://user:pw@api.test/hook" },
		"long callback":     func(m map[string]any) { m["callback_url"] = "http://api.test/" + strings.Repeat("a", 2100) },
		"unknown field":     func(m map[string]any) { m["currency"] = "IDR" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			body := valid()
			mutate(body)
			if resp, out := env.do(http.MethodPost, "/intents", uuid.NewString(), body); resp.StatusCode != http.StatusBadRequest {
				t.Fatalf("status %d body %s", resp.StatusCode, out)
			}
		})
	}
	if resp, _ := env.do(http.MethodPost, "/intents", strings.Repeat("k", 256), valid()); resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("long key: %d", resp.StatusCode)
	}
	if env.store.Count() != 0 {
		t.Fatalf("invalid requests created %d intents", env.store.Count())
	}
}

// C6 over HTTP: same key + same payload -> same intent (201 then 200 replay); different payload -> 422.
func TestCreateIntentIdempotencyKeyOverHTTP(t *testing.T) {
	env := newSimEnv(t, Chaos{}, nil)
	orderID := uuid.New()
	body := map[string]any{"order_id": orderID, "amount": 1000, "callback_url": "http://api.test/hook"}
	first, firstBody := env.do(http.MethodPost, "/intents", orderID.String(), body)
	again, againBody := env.do(http.MethodPost, "/intents", orderID.String(), body)
	if first.StatusCode != http.StatusCreated || again.StatusCode != http.StatusOK {
		t.Fatalf("statuses %d, %d", first.StatusCode, again.StatusCode)
	}
	if again.Header.Get(HeaderReplayed) != "true" || first.Header.Get(HeaderReplayed) != "" {
		t.Fatal("replay header must mark only the replayed answer")
	}
	if !bytes.Equal(firstBody, againBody) {
		t.Fatalf("replayed body differs:\n%s\n%s", firstBody, againBody)
	}
	body["amount"] = 2000
	if resp, out := env.do(http.MethodPost, "/intents", orderID.String(), body); resp.StatusCode != http.StatusUnprocessableEntity ||
		!strings.Contains(string(out), "IDEMPOTENCY_KEY_REUSED") {
		t.Fatalf("payload mismatch: %d %s", resp.StatusCode, out)
	}
	if env.store.Count() != 1 {
		t.Fatalf("intents = %d, want 1", env.store.Count())
	}
}

// C6 under concurrency, through the real API client (internal/order/payment), which sends
// Idempotency-Key = order_id.
func TestConcurrentAPIClientCallsForOneOrderCreateOneIntent(t *testing.T) {
	env := newSimEnv(t, Chaos{}, nil)
	client, err := payment.NewHTTPClient(env.api.URL, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	req := payment.IntentRequest{OrderID: uuid.New(), AmountIDR: 900_000, CallbackURL: "http://api.test/hook"}
	const n = 30
	refs := make([]string, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			intent, err := client.CreateIntent(context.Background(), req)
			if err != nil {
				t.Errorf("CreateIntent: %v", err)
				return
			}
			refs[i] = intent.PaymentRef
		}()
	}
	close(start)
	wg.Wait()
	for i := range refs {
		if refs[i] != refs[0] {
			t.Fatalf("call %d got %s, want %s", i, refs[i], refs[0])
		}
	}
	if env.store.Count() != 1 {
		t.Fatalf("intents = %d, want 1", env.store.Count())
	}
}

// C6 for the unknown-outcome case: the simulator creates the intent but answers after the API client has
// timed out. The API's retry with the same key must get that same intent, not a second one.
func TestTimedOutCreateIsConvergedByRetry(t *testing.T) {
	env := newSimEnv(t, Chaos{}, nil)
	var stalled atomic.Bool
	release := make(chan struct{})
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Forward to the simulator, then hold the first answer back until the client gave up.
		rec := httptest.NewRecorder()
		env.api.Config.Handler.ServeHTTP(rec, r)
		if stalled.CompareAndSwap(false, true) {
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		for k, v := range rec.Header() {
			w.Header()[k] = v
		}
		w.WriteHeader(rec.Code)
		if _, err := w.Write(rec.Body.Bytes()); err != nil {
			return
		}
	}))
	t.Cleanup(slow.Close)
	t.Cleanup(func() { close(release) })

	client, err := payment.NewHTTPClient(slow.URL, 200*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	req := payment.IntentRequest{OrderID: uuid.New(), AmountIDR: 500_000, CallbackURL: "http://api.test/hook"}
	if _, err := client.CreateIntent(context.Background(), req); err == nil {
		t.Fatal("first call must time out")
	}
	if env.store.Count() != 1 {
		t.Fatalf("precondition: the timed-out call created the intent, count=%d", env.store.Count())
	}
	retry, err := client.CreateIntent(context.Background(), req)
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	created, _, err := env.store.Create(req.OrderID.String(), CreateIntentInput{OrderID: req.OrderID, AmountIDR: req.AmountIDR, CallbackURL: req.CallbackURL})
	if err != nil || retry.PaymentRef != created.Ref || env.store.Count() != 1 {
		t.Fatalf("retry got %s, stored %s, count %d (%v)", retry.PaymentRef, created.Ref, env.store.Count(), err)
	}
}

func TestHealthz(t *testing.T) {
	env := newSimEnv(t, Chaos{}, nil)
	if resp, body := env.do(http.MethodGet, "/healthz", "", nil); resp.StatusCode != http.StatusOK || !strings.Contains(string(body), "ok") {
		t.Fatalf("healthz: %d %s", resp.StatusCode, body)
	}
}
