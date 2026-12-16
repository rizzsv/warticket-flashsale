//go:build integration

package idempotency

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

const (
	testTTL         = 24 * time.Hour
	testLockTimeout = time.Minute
)

var testPG *testutil.PostgresEnv

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	env, err := testutil.StartPostgres(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start postgres testcontainer: %v\n", err)
		os.Exit(1)
	}
	testPG = env

	code := m.Run()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if closeErr := testPG.Close(closeCtx); closeErr != nil {
		fmt.Fprintf(os.Stderr, "close postgres testcontainer: %v\n", closeErr)
	}
	closeCancel()
	os.Exit(code)
}

type fixture struct {
	ctx    context.Context
	store  *PostgresStore
	userA  uuid.UUID
	userB  uuid.UUID
	calls  *atomic.Int32
	status *atomic.Int32
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	t.Cleanup(cancel)
	if err := testPG.TruncateAll(ctx); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	store, err := NewPostgresStore(testPG.Pool, testTTL, testLockTimeout)
	if err != nil {
		t.Fatalf("new store: %v", err)
	}
	f := &fixture{ctx: ctx, store: store, userA: uuid.New(), userB: uuid.New(), calls: new(atomic.Int32), status: new(atomic.Int32)}
	f.status.Store(http.StatusCreated)
	for _, u := range []uuid.UUID{f.userA, f.userB} {
		if _, err := testPG.Pool.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'hash', 'user')`,
			u, u.String()+"@test.local"); err != nil {
			t.Fatalf("insert user: %v", err)
		}
	}
	return f
}

func (f *fixture) handlerFor(user uuid.UUID) http.Handler {
	return New(f.store, userFn(user), discard()).Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		n := f.calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Location", fmt.Sprintf("/v1/orders/%d", n))
		w.Header().Set("X-Idem-Exec", fmt.Sprintf("%d", n))
		w.WriteHeader(int(f.status.Load()))
		writeString(w, fmt.Sprintf(`{"execution":%d}`, n))
	}))
}

func (f *fixture) backdate(t *testing.T, user uuid.UUID, key, column string, age time.Duration) {
	t.Helper()
	q := fmt.Sprintf(`UPDATE idempotency_keys SET %s = now() - make_interval(secs => $3) WHERE user_id = $1 AND key = $2`, column)
	if _, err := testPG.Pool.Exec(f.ctx, q, user, key, age.Seconds()); err != nil {
		t.Fatalf("backdate %s: %v", column, err)
	}
}

func (f *fixture) rowStatus(t *testing.T, user uuid.UUID, key string) (string, bool) {
	t.Helper()
	var st string
	err := testPG.Pool.QueryRow(f.ctx, `SELECT status FROM idempotency_keys WHERE user_id = $1 AND key = $2`, user, key).Scan(&st)
	if err != nil {
		return "", false
	}
	return st, true
}

func TestIntegrationSequentialReplayIsByteIdentical(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)
	key := uuid.NewString()

	first := do(h, key, `{"reservation_id":"r1"}`)
	second := do(h, key, `{"reservation_id":"r1"}`)

	if f.calls.Load() != 1 {
		t.Fatalf("handler must run once, ran %d", f.calls.Load())
	}
	if second.Code != first.Code || second.Body.String() != first.Body.String() {
		t.Fatalf("replay differs: %d %q vs %d %q", first.Code, first.Body.String(), second.Code, second.Body.String())
	}
	if second.Header().Get(HeaderReplayed) != "true" ||
		second.Header().Get("Content-Type") != "application/json" ||
		second.Header().Get("Location") != "/v1/orders/1" ||
		second.Header().Get("X-Idem-Exec") != "1" {
		t.Fatalf("replay headers wrong: %v", second.Header())
	}
	if st, ok := f.rowStatus(t, f.userA, key); !ok || st != "COMPLETED" {
		t.Fatalf("row should be COMPLETED, got %q ok=%v", st, ok)
	}
}

func TestIntegrationParallelSameKeyExecutesExactlyOnce(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	var execs atomic.Int32

	// Handler holds IN_PROGRESS until every contender has been answered, so the outcome is deterministic.
	h := New(f.store, userFn(f.userA), discard()).Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		execs.Add(1)
		entered <- struct{}{}
		<-release
		w.WriteHeader(http.StatusCreated)
		writeString(w, `{"ok":true}`)
	}))

	owner := make(chan *httptest.ResponseRecorder, 1)
	go func() { owner <- do(h, key, `{"x":1}`) }()
	<-entered

	const contenders = 20
	var wg sync.WaitGroup
	var conflicts atomic.Int32
	start := make(chan struct{})
	wg.Add(contenders)
	for range contenders {
		go func() {
			defer wg.Done()
			<-start
			if do(h, key, `{"x":1}`).Code == http.StatusConflict {
				conflicts.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()
	close(release)

	if rec := <-owner; rec.Code != http.StatusCreated {
		t.Fatalf("owner must complete with 201, got %d", rec.Code)
	}
	if execs.Load() != 1 {
		t.Fatalf("handler must execute exactly once across parallel requests, ran %d", execs.Load())
	}
	if conflicts.Load() != contenders {
		t.Fatalf("all %d concurrent duplicates must get 409, got %d", contenders, conflicts.Load())
	}
}

func TestIntegrationRacingFirstRequestsOneWinner(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)
	key := uuid.NewString()

	const n = 30
	start := make(chan struct{})
	var wg sync.WaitGroup
	var created atomic.Int32
	wg.Add(n)
	for range n {
		go func() {
			defer wg.Done()
			<-start
			rec := do(h, key, `{"x":1}`)
			if rec.Code == http.StatusCreated && rec.Header().Get(HeaderReplayed) == "" {
				created.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if f.calls.Load() != 1 || created.Load() != 1 {
		t.Fatalf("exactly one request may execute: calls=%d created=%d", f.calls.Load(), created.Load())
	}
}

func TestIntegrationDifferentKeysRunIndependentlyInParallel(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)

	const n = 25
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(n)
	for range n {
		key := uuid.NewString()
		go func() {
			defer wg.Done()
			<-start
			do(h, key, `{"x":1}`)
		}()
	}
	close(start)
	wg.Wait()

	if f.calls.Load() != n {
		t.Fatalf("each distinct key must execute once: %d/%d", f.calls.Load(), n)
	}
}

func TestIntegrationSameKeyDifferentPayloadIs422(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)
	key := uuid.NewString()

	do(h, key, `{"x":1}`)
	if got := do(h, key, `{"x":2}`).Code; got != http.StatusUnprocessableEntity {
		t.Fatalf("want 422, got %d", got)
	}
	if f.calls.Load() != 1 {
		t.Fatalf("mismatch must not execute the handler, calls=%d", f.calls.Load())
	}
}

func TestIntegrationKeysAreScopedPerUser(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()

	recA := do(f.handlerFor(f.userA), key, `{}`)
	recB := do(f.handlerFor(f.userB), key, `{}`)

	if f.calls.Load() != 2 {
		t.Fatalf("both users must execute, calls=%d", f.calls.Load())
	}
	if recB.Header().Get(HeaderReplayed) != "" || recA.Body.String() == recB.Body.String() {
		t.Fatalf("user B must not receive user A's response: A=%q B=%q", recA.Body.String(), recB.Body.String())
	}
}

func TestIntegrationServerErrorReleasesKeyAndClientErrorIsReplayed(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)
	key := uuid.NewString()

	f.status.Store(http.StatusInternalServerError)
	do(h, key, `{}`)
	if _, ok := f.rowStatus(t, f.userA, key); ok {
		t.Fatal("5xx must delete the key row")
	}

	f.status.Store(http.StatusUnprocessableEntity)
	do(h, key, `{}`)
	replay := do(h, key, `{}`)
	if replay.Code != http.StatusUnprocessableEntity || replay.Header().Get(HeaderReplayed) != "true" || f.calls.Load() != 2 {
		t.Fatalf("4xx must be stored: code=%d replayed=%q calls=%d", replay.Code, replay.Header().Get(HeaderReplayed), f.calls.Load())
	}
}

func TestIntegrationTTLExpiryAllowsFreshExecution(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)
	key := uuid.NewString()

	do(h, key, `{"x":1}`)
	f.backdate(t, f.userA, key, "created_at", testTTL+time.Hour)

	// Expired key may be reused, even for a different payload, and executes again.
	rec := do(h, key, `{"x":2}`)
	if rec.Code != http.StatusCreated || rec.Header().Get(HeaderReplayed) != "" || f.calls.Load() != 2 {
		t.Fatalf("expired key must execute fresh: code=%d replayed=%q calls=%d", rec.Code, rec.Header().Get(HeaderReplayed), f.calls.Load())
	}
	if replay := do(h, key, `{"x":2}`); replay.Header().Get(HeaderReplayed) != "true" {
		t.Fatal("renewed key must replay again within its new TTL")
	}
}

func TestIntegrationStaleInProgressIsRecoveredAfterCrash(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()
	hash := "h-crash"

	// Simulate a worker that crashed after claiming the key and never completed it.
	crashed, err := f.store.Begin(f.ctx, f.userA, key, hash)
	if err != nil || crashed.Outcome != OutcomeAcquired {
		t.Fatalf("initial claim: %+v err=%v", crashed, err)
	}

	fresh, err := f.store.Begin(f.ctx, f.userA, key, hash)
	if err != nil || fresh.Outcome != OutcomeInProgress {
		t.Fatalf("a live owner must block duplicates: %+v err=%v", fresh, err)
	}

	f.backdate(t, f.userA, key, "locked_at", testLockTimeout+time.Minute)

	other, err := f.store.Begin(f.ctx, f.userA, key, "different-hash")
	if err != nil || other.Outcome != OutcomeMismatch {
		t.Fatalf("stale takeover is only for the same payload: %+v err=%v", other, err)
	}

	taken, err := f.store.Begin(f.ctx, f.userA, key, hash)
	if err != nil || taken.Outcome != OutcomeAcquired || taken.Token == crashed.Token {
		t.Fatalf("stale in-progress key must be taken over with a new token: %+v err=%v", taken, err)
	}

	// The crashed owner waking up later must not overwrite the new owner's result.
	if err := f.store.Complete(f.ctx, f.userA, key, crashed.Token, Response{StatusCode: 201, Body: []byte(`{"old":true}`)}); !errors.Is(err, ErrLockLost) {
		t.Fatalf("zombie owner must get ErrLockLost, got %v", err)
	}
	if err := f.store.Complete(f.ctx, f.userA, key, taken.Token, Response{StatusCode: 201, Body: []byte(`{"new":true}`)}); err != nil {
		t.Fatalf("current owner must complete: %v", err)
	}

	replay, err := f.store.Begin(f.ctx, f.userA, key, hash)
	if err != nil || replay.Outcome != OutcomeReplay || string(replay.Response.Body) != `{"new":true}` {
		t.Fatalf("replay must return the current owner's response: %+v err=%v", replay, err)
	}
}

func TestIntegrationReleaseRequiresOwnership(t *testing.T) {
	f := newFixture(t)
	key := uuid.NewString()

	owner, err := f.store.Begin(f.ctx, f.userA, key, "h")
	if err != nil || owner.Outcome != OutcomeAcquired {
		t.Fatalf("claim: %+v err=%v", owner, err)
	}
	if err := f.store.Release(f.ctx, f.userA, key, uuid.New()); err != nil {
		t.Fatalf("release with wrong token should be a no-op, got %v", err)
	}
	if _, ok := f.rowStatus(t, f.userA, key); !ok {
		t.Fatal("foreign token must not delete the key")
	}
	if err := f.store.Release(f.ctx, f.userA, key, owner.Token); err != nil {
		t.Fatalf("release: %v", err)
	}
	if _, ok := f.rowStatus(t, f.userA, key); ok {
		t.Fatal("owner release must delete the key")
	}
}

func TestIntegrationDeleteExpiredOnlyRemovesOldKeys(t *testing.T) {
	f := newFixture(t)
	h := f.handlerFor(f.userA)
	oldKey, freshKey := uuid.NewString(), uuid.NewString()

	do(h, oldKey, `{}`)
	do(h, freshKey, `{}`)
	f.backdate(t, f.userA, oldKey, "created_at", testTTL+time.Minute)

	n, err := f.store.DeleteExpired(f.ctx)
	if err != nil || n != 1 {
		t.Fatalf("expected exactly 1 expired key deleted, got %d err=%v", n, err)
	}
	if _, ok := f.rowStatus(t, f.userA, oldKey); ok {
		t.Fatal("expired key must be removed")
	}
	if _, ok := f.rowStatus(t, f.userA, freshKey); !ok {
		t.Fatal("fresh key must be kept")
	}
}

func TestIntegrationBinaryResponseReplaysExactly(t *testing.T) {
	f := newFixture(t)
	h := New(f.store, userFn(f.userA), discard()).Handler(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		if _, err := w.Write([]byte{0x00, 0xff, 0x10, 0x80}); err != nil {
			panic(err)
		}
	}))
	key := uuid.NewString()

	first := do(h, key, strings.Repeat("a", 100))
	second := do(h, key, strings.Repeat("a", 100))
	if first.Body.String() != second.Body.String() || second.Header().Get(HeaderReplayed) != "true" {
		t.Fatalf("non-JSON bytes must replay exactly: %q vs %q", first.Body.Bytes(), second.Body.Bytes())
	}
}
