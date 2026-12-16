package idempotency

import (
	"context"
	"errors"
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
	"github.com/jackc/pgx/v5/pgtype"

	idempotencydb "github.com/rizzsv/warticket-flashsale/internal/platform/idempotency/db"
)

type fakeEntry struct {
	hash       string
	inProgress bool
	token      uuid.UUID
	resp       Response
}

// fakeStore mirrors the persisted semantics in memory for middleware unit tests.
type fakeStore struct {
	mu          sync.Mutex
	entries     map[string]*fakeEntry
	completeErr error
	beginErr    error
}

func newFakeStore() *fakeStore { return &fakeStore{entries: make(map[string]*fakeEntry)} }

func (f *fakeStore) id(u uuid.UUID, key string) string { return u.String() + "|" + key }

func (f *fakeStore) Begin(_ context.Context, u uuid.UUID, key, hash string) (Claim, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.beginErr != nil {
		return Claim{}, f.beginErr
	}
	e, ok := f.entries[f.id(u, key)]
	if !ok {
		tok := uuid.New()
		f.entries[f.id(u, key)] = &fakeEntry{hash: hash, inProgress: true, token: tok}
		return Claim{Outcome: OutcomeAcquired, Token: tok}, nil
	}
	if e.hash != hash {
		return Claim{Outcome: OutcomeMismatch}, nil
	}
	if e.inProgress {
		return Claim{Outcome: OutcomeInProgress}, nil
	}
	return Claim{Outcome: OutcomeReplay, Response: e.resp}, nil
}

func (f *fakeStore) Complete(_ context.Context, u uuid.UUID, key string, token uuid.UUID, resp Response) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.completeErr != nil {
		return f.completeErr
	}
	e, ok := f.entries[f.id(u, key)]
	if !ok || e.token != token {
		return ErrLockLost
	}
	e.inProgress = false
	e.resp = resp
	return nil
}

func (f *fakeStore) Release(_ context.Context, u uuid.UUID, key string, token uuid.UUID) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if e, ok := f.entries[f.id(u, key)]; ok && e.token == token && e.inProgress {
		delete(f.entries, f.id(u, key))
	}
	return nil
}

func (f *fakeStore) has(u uuid.UUID, key string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, ok := f.entries[f.id(u, key)]
	return ok
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func writeString(w io.Writer, s string) {
	if _, err := io.WriteString(w, s); err != nil {
		panic(err)
	}
}

func userFn(u uuid.UUID) UserIDFunc {
	return func(*http.Request) (uuid.UUID, bool) { return u, true }
}

func do(h http.Handler, key, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/checkout", strings.NewReader(body))
	if key != "" {
		req.Header.Set(HeaderKey, key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func countingHandler(calls *atomic.Int32, status int, body string) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Location", "/v1/orders/abc")
		w.Header().Set("X-Order-Version", "1")
		w.Header().Set("Set-Cookie", "sid=secret")
		w.WriteHeader(status)
		writeString(w, body)
	})
}

func TestMiddlewareSequentialReplay(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	m := New(newFakeStore(), userFn(uuid.New()), discard())
	h := m.Handler(countingHandler(&calls, http.StatusCreated, `{"order_id":"abc"}`))
	key := uuid.NewString()

	first := do(h, key, `{"reservation_id":"r1"}`)
	second := do(h, key, `{"reservation_id":"r1"}`)

	if calls.Load() != 1 {
		t.Fatalf("handler must run exactly once, ran %d times", calls.Load())
	}
	if first.Code != http.StatusCreated || second.Code != http.StatusCreated {
		t.Fatalf("status mismatch: %d vs %d", first.Code, second.Code)
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("replayed body differs: %q vs %q", first.Body.String(), second.Body.String())
	}
	if got := second.Header().Get(HeaderReplayed); got != "true" {
		t.Fatalf("expected %s=true on replay, got %q", HeaderReplayed, got)
	}
	if first.Header().Get(HeaderReplayed) != "" {
		t.Fatal("original response must not carry the replay header")
	}
	if second.Header().Get("Content-Type") != "application/json" {
		t.Fatalf("content-type not replayed: %q", second.Header().Get("Content-Type"))
	}
	if second.Header().Get("Location") != "/v1/orders/abc" || second.Header().Get("X-Order-Version") != "1" {
		t.Fatalf("application headers not replayed: %v", second.Header())
	}
	if second.Header().Get("Set-Cookie") != "" {
		t.Fatal("excluded Set-Cookie header must never be persisted or replayed")
	}
}

func TestMiddlewareValidationAndMismatch(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	m := New(newFakeStore(), userFn(uuid.New()), discard())
	h := m.Handler(countingHandler(&calls, http.StatusOK, `{}`))
	key := uuid.NewString()

	tests := []struct {
		name  string
		key   string
		body  string
		want  int
		setup func()
	}{
		{name: "missing key", key: "", body: `{}`, want: http.StatusBadRequest},
		{name: "non-uuid key", key: "not-a-uuid", body: `{}`, want: http.StatusBadRequest},
		{name: "first use ok", key: key, body: `{"a":1}`, want: http.StatusOK},
		{name: "same key different body", key: key, body: `{"a":2}`, want: http.StatusUnprocessableEntity},
		{name: "same key same body replays", key: key, body: `{"a":1}`, want: http.StatusOK},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := do(h, tc.key, tc.body).Code; got != tc.want {
				t.Fatalf("want %d, got %d", tc.want, got)
			}
		})
	}
	if calls.Load() != 1 {
		t.Fatalf("handler must run once, ran %d", calls.Load())
	}
}

func TestMiddlewareDifferentPathIsDifferentRequest(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	m := New(newFakeStore(), userFn(uuid.New()), discard())
	h := m.Handler(countingHandler(&calls, http.StatusOK, `{}`))
	key := uuid.NewString()

	a := httptest.NewRequest(http.MethodPost, "/v1/checkout", strings.NewReader(`{}`))
	a.Header.Set(HeaderKey, key)
	b := httptest.NewRequest(http.MethodPost, "/v1/pay", strings.NewReader(`{}`))
	b.Header.Set(HeaderKey, key)

	h.ServeHTTP(httptest.NewRecorder(), a)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, b)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("same key on a different path must be rejected with 422, got %d", rec.Code)
	}
}

func TestMiddlewareConcurrentSameKeyOneProcessedOtherConflict(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	entered := make(chan struct{})
	release := make(chan struct{})
	var calls atomic.Int32

	h := New(store, userFn(uuid.New()), discard()).Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		close(entered)
		<-release
		w.WriteHeader(http.StatusCreated)
	}))
	key := uuid.NewString()

	firstDone := make(chan *httptest.ResponseRecorder, 1)
	go func() { firstDone <- do(h, key, `{"x":1}`) }()
	<-entered // first request is now IN_PROGRESS inside the handler

	second := do(h, key, `{"x":1}`)
	if second.Code != http.StatusConflict {
		t.Fatalf("concurrent duplicate must get 409, got %d", second.Code)
	}
	if second.Header().Get("Retry-After") == "" {
		t.Fatal("409 in-progress response should carry Retry-After")
	}

	close(release)
	if first := <-firstDone; first.Code != http.StatusCreated {
		t.Fatalf("first request should complete with 201, got %d", first.Code)
	}
	if calls.Load() != 1 {
		t.Fatalf("handler must run once, ran %d", calls.Load())
	}
	if third := do(h, key, `{"x":1}`); third.Code != http.StatusCreated || third.Header().Get(HeaderReplayed) != "true" {
		t.Fatalf("after completion the key must replay, got %d replayed=%q", third.Code, third.Header().Get(HeaderReplayed))
	}
}

func TestMiddlewareManyParallelSameKeyRunsHandlerOnce(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	h := New(newFakeStore(), userFn(uuid.New()), discard()).Handler(countingHandler(&calls, http.StatusCreated, `{"ok":true}`))
	key := uuid.NewString()

	const n = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	var created, conflict, replayed atomic.Int32
	wg.Add(n)
	for range n {
		go func() {
			defer wg.Done()
			<-start
			rec := do(h, key, `{"x":1}`)
			switch {
			case rec.Code == http.StatusConflict:
				conflict.Add(1)
			case rec.Header().Get(HeaderReplayed) == "true":
				replayed.Add(1)
			case rec.Code == http.StatusCreated:
				created.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if calls.Load() != 1 || created.Load() != 1 {
		t.Fatalf("exactly one request must execute: calls=%d created=%d", calls.Load(), created.Load())
	}
	if created.Load()+conflict.Load()+replayed.Load() != n {
		t.Fatalf("every request must be accounted for: %d/%d/%d", created.Load(), conflict.Load(), replayed.Load())
	}
}

func TestMiddlewareUserIsolation(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	var calls atomic.Int32
	userA, userB := uuid.New(), uuid.New()
	key := uuid.NewString()

	hA := New(store, userFn(userA), discard()).Handler(countingHandler(&calls, http.StatusCreated, `{"owner":"A"}`))
	hB := New(store, userFn(userB), discard()).Handler(countingHandler(&calls, http.StatusCreated, `{"owner":"B"}`))

	recA := do(hA, key, `{}`)
	recB := do(hB, key, `{}`)

	if calls.Load() != 2 {
		t.Fatalf("each user must execute independently, calls=%d", calls.Load())
	}
	if recB.Header().Get(HeaderReplayed) != "" || strings.Contains(recB.Body.String(), `"A"`) {
		t.Fatalf("user B must not replay user A's response: %q", recB.Body.String())
	}
	if !strings.Contains(recA.Body.String(), `"A"`) {
		t.Fatalf("unexpected user A body %q", recA.Body.String())
	}
}

func TestMiddlewareServerErrorReleasesKeyAndClientErrorIsStored(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	uid := uuid.New()
	var calls atomic.Int32
	status := atomic.Int32{}
	status.Store(http.StatusInternalServerError)

	h := New(store, userFn(uid), discard()).Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(int(status.Load()))
	}))
	key := uuid.NewString()

	if got := do(h, key, `{}`).Code; got != http.StatusInternalServerError {
		t.Fatalf("want 500, got %d", got)
	}
	if store.has(uid, key) {
		t.Fatal("5xx must release the key so the client can retry")
	}

	status.Store(http.StatusUnprocessableEntity)
	if got := do(h, key, `{}`).Code; got != http.StatusUnprocessableEntity {
		t.Fatalf("retry after 5xx must re-execute, got %d", got)
	}
	replay := do(h, key, `{}`)
	if replay.Code != http.StatusUnprocessableEntity || replay.Header().Get(HeaderReplayed) != "true" {
		t.Fatalf("4xx is deterministic and must be stored/replayed: %d %q", replay.Code, replay.Header().Get(HeaderReplayed))
	}
	if calls.Load() != 2 {
		t.Fatalf("expected 2 executions (500 then 422), got %d", calls.Load())
	}
}

func TestMiddlewarePanicReleasesKey(t *testing.T) {
	t.Parallel()
	store := newFakeStore()
	uid := uuid.New()
	h := New(store, userFn(uid), discard()).Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	key := uuid.NewString()

	func() {
		defer func() {
			if recover() == nil {
				t.Error("panic must propagate to the outer recoverer")
			}
		}()
		do(h, key, `{}`)
	}()

	if store.has(uid, key) {
		t.Fatal("panicking handler must release the key")
	}
}

func TestMiddlewareStoreFailures(t *testing.T) {
	t.Parallel()
	t.Run("begin failure returns 500 without running handler", func(t *testing.T) {
		store := newFakeStore()
		store.beginErr = errors.New("db down")
		var calls atomic.Int32
		h := New(store, userFn(uuid.New()), discard()).Handler(countingHandler(&calls, http.StatusOK, `{}`))
		rec := do(h, uuid.NewString(), `{}`)
		if rec.Code != http.StatusInternalServerError || calls.Load() != 0 {
			t.Fatalf("want 500 and no execution, got %d calls=%d", rec.Code, calls.Load())
		}
		if strings.Contains(rec.Body.String(), "db down") {
			t.Fatal("internal error details leaked")
		}
	})

	t.Run("complete failure still returns the handler response", func(t *testing.T) {
		store := newFakeStore()
		store.completeErr = errors.New("db down")
		var calls atomic.Int32
		h := New(store, userFn(uuid.New()), discard()).Handler(countingHandler(&calls, http.StatusCreated, `{"ok":true}`))
		rec := do(h, uuid.NewString(), `{}`)
		if rec.Code != http.StatusCreated || rec.Body.String() != `{"ok":true}` {
			t.Fatalf("effect already happened; client must receive it: %d %q", rec.Code, rec.Body.String())
		}
	})

	t.Run("unauthenticated request is rejected", func(t *testing.T) {
		h := New(newFakeStore(), func(*http.Request) (uuid.UUID, bool) { return uuid.Nil, false }, discard()).
			Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("handler must not run") }))
		if got := do(h, uuid.NewString(), `{}`).Code; got != http.StatusUnauthorized {
			t.Fatalf("want 401, got %d", got)
		}
	})
}

func TestMiddlewareBodyLimitsAndOverflow(t *testing.T) {
	t.Parallel()
	t.Run("oversized request body is rejected", func(t *testing.T) {
		m := New(newFakeStore(), userFn(uuid.New()), discard())
		m.maxBodyBytes = 8
		h := m.Handler(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("handler must not run") }))
		if got := do(h, uuid.NewString(), strings.Repeat("x", 64)).Code; got != http.StatusRequestEntityTooLarge {
			t.Fatalf("want 413, got %d", got)
		}
	})

	t.Run("oversized response is delivered but key is released", func(t *testing.T) {
		store := newFakeStore()
		uid := uuid.New()
		m := New(store, userFn(uid), discard())
		m.maxBodyBytes = 16
		h := m.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeString(w, strings.Repeat("y", 64))
		}))
		key := uuid.NewString()
		rec := do(h, key, `{}`)
		if rec.Code != http.StatusOK || rec.Body.Len() != 64 {
			t.Fatalf("client must still receive the full response: %d len=%d", rec.Code, rec.Body.Len())
		}
		if store.has(uid, key) {
			t.Fatal("unstorable response must release the key")
		}
	})
}

func TestHandlerRestoresBodyForNextHandler(t *testing.T) {
	t.Parallel()
	h := New(newFakeStore(), userFn(uuid.New()), discard()).Handler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, err := io.ReadAll(r.Body)
		if err != nil {
			panic(err)
		}
		writeString(w, string(b))
	}))
	if got := do(h, uuid.NewString(), `{"hello":"world"}`).Body.String(); got != `{"hello":"world"}` {
		t.Fatalf("downstream handler must see the original body, got %q", got)
	}
}

type stubExpirer struct {
	calls atomic.Int32
	n     int64
	err   error
	tick  chan struct{}
}

func (s *stubExpirer) DeleteExpired(_ context.Context) (int64, error) {
	c := s.calls.Add(1)
	if c == 1 && s.err != nil {
		return 0, s.err
	}
	select {
	case s.tick <- struct{}{}:
	default:
	}
	return s.n, nil
}

func TestStoreHelpersAndCleanupLoop(t *testing.T) {
	t.Parallel()

	if _, err := NewPostgresStore(nil, 0, time.Minute); err == nil {
		t.Fatal("expected error for non-positive ttl")
	}
	if _, err := NewPostgresStore(nil, time.Hour, 0); err == nil {
		t.Fatal("expected error for non-positive lockTimeout")
	}
	if s, err := NewPostgresStore(nil, time.Hour, time.Minute); err != nil || s == nil {
		t.Fatalf("expected valid NewPostgresStore, got s=%v err=%v", s, err)
	}

	if _, err := validHTTPStatusInt32(99); err == nil {
		t.Fatal("expected invalid HTTP status < 100")
	}
	if _, err := validHTTPStatusInt32(600); err == nil {
		t.Fatal("expected invalid HTTP status > 599")
	}
	if code, err := validHTTPStatusInt32(201); err != nil || code != 201 {
		t.Fatalf("expected 201, got %d err=%v", code, err)
	}

	if _, err := responseFromRow(idempotencydb.GetKeyRow{}); err == nil {
		t.Fatal("expected error when ResponseCode is invalid")
	}
	if _, err := responseFromRow(idempotencydb.GetKeyRow{
		ResponseCode:    pgtype.Int4{Int32: 200, Valid: true},
		ResponseHeaders: []byte(`{bad-json`),
	}); err == nil {
		t.Fatal("expected error on corrupt header JSON")
	}
	// Legacy flat map[string]string decode compatibility.
	legacyResp, err := responseFromRow(idempotencydb.GetKeyRow{
		ResponseCode:    pgtype.Int4{Int32: 201, Valid: true},
		ResponseHeaders: []byte(`{"Content-Type":"application/json"}`),
		ResponseBody:    []byte(`{"ok":true}`),
	})
	if err != nil || legacyResp.Headers.Get("Content-Type") != "application/json" {
		t.Fatalf("legacy flat header decode failed: %+v err=%v", legacyResp, err)
	}
	if got := nonNilBytes(nil); got == nil || len(got) != 0 {
		t.Fatalf("expected empty non-nil slice, got %v", got)
	}

	// Nil request Body and nil logger safety.
	m := New(newFakeStore(), userFn(uuid.New()), nil)
	h := m.Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		writeString(w, "ok") // implicit 200 without WriteHeader
	}))
	req, err := http.NewRequest(http.MethodPost, "/v1/checkout", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set(HeaderKey, "  "+uuid.NewString()+"  ")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("expected 200 ok for nil body, got %d %q", rec.Code, rec.Body.String())
	}

	// RunCleanup recovers from transient error, logs deleted keys, and stops on ctx cancel.
	exp := &stubExpirer{n: 3, err: errors.New("transient db blip"), tick: make(chan struct{}, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunCleanup(ctx, exp, 5*time.Millisecond, nil)
	}()

	select {
	case <-exp.tick:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for RunCleanup tick")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("RunCleanup did not exit after ctx cancel")
	}
	if exp.calls.Load() < 2 {
		t.Fatalf("expected at least 2 cleanup calls (error + success), got %d", exp.calls.Load())
	}
}
