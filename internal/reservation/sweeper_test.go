package reservation

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

type fakeSweeperTx struct {
	pgx.Tx
	commitErr   error
	rollbackErr error
	committed   bool
	rolledBack  bool
}

func (f *fakeSweeperTx) Commit(_ context.Context) error {
	if f.commitErr != nil {
		return f.commitErr
	}
	f.committed = true
	return nil
}

func (f *fakeSweeperTx) Rollback(_ context.Context) error {
	f.rolledBack = true
	return f.rollbackErr
}

type fakeSweeperBeginner struct {
	mu        sync.Mutex
	beginErr  error
	commitErr error
	lastTx    *fakeSweeperTx
}

func (b *fakeSweeperBeginner) BeginTx(_ context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	if b.beginErr != nil {
		return nil, b.beginErr
	}
	tx := &fakeSweeperTx{commitErr: b.commitErr}
	b.mu.Lock()
	b.lastTx = tx
	b.mu.Unlock()
	return tx, nil
}

type failingReleaseOnceStore struct {
	*memoryStockStore
	failID uuid.UUID
	err    error
}

func (f *failingReleaseOnceStore) ReleaseOnce(ctx context.Context, catID, resvID uuid.UUID, qty, quota int32) (int32, bool, error) {
	if resvID == f.failID {
		return 0, false, f.err
	}
	return f.memoryStockStore.ReleaseOnce(ctx, catID, resvID, qty, quota)
}

func newStubCatalog(ev catalog.Event, cat catalog.TicketCategory) *stubCatalogLookup {
	return &stubCatalogLookup{
		events: map[uuid.UUID]catalog.Event{ev.ID: ev},
		cats:   map[uuid.UUID]catalog.TicketCategory{cat.ID: cat},
	}
}

func TestSweeperSweepOnceExpiresEligibleOnly(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	eventID := uuid.New()
	catID := uuid.New()
	cat := catalog.TicketCategory{ID: catID, EventID: eventID, Quota: 100, Sold: 0, PriceIDR: 500000}
	ev := catalog.Event{ID: eventID, Status: "PUBLISHED"}

	repo := newMemoryResvRepo(nowFn)
	exp1 := uuid.New()
	exp2 := uuid.New()
	active := uuid.New()
	released := uuid.New()
	converted := uuid.New()

	repo.byID[exp1] = Reservation{ID: exp1, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 2, Status: StatusHeld, ExpiresAt: now.Add(-2 * time.Minute)}
	repo.byID[exp2] = Reservation{ID: exp2, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 3, Status: StatusHeld, ExpiresAt: now.Add(-1 * time.Second)}
	repo.byID[active] = Reservation{ID: active, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 1, Status: StatusHeld, ExpiresAt: now.Add(5 * time.Minute)}
	repo.byID[released] = Reservation{ID: released, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 4, Status: StatusReleased, ExpiresAt: now.Add(-5 * time.Minute)}
	repo.byID[converted] = Reservation{ID: converted, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 2, Status: StatusConverted, ExpiresAt: now.Add(-5 * time.Minute)}

	store := newMemoryStockStore()
	store.balances[catID] = 90
	locker := newMemoryLocker()
	locker.ttlKeys[exp1] = 10 * time.Minute
	locker.ttlKeys[exp2] = 10 * time.Minute
	beginner := &fakeSweeperBeginner{}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	sweeper := NewSweeper(repo, beginner, newStubCatalog(ev, cat), store, locker, time.Second, 100, log)
	sweeper.nowFn = nowFn

	res, err := sweeper.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("SweepOnce: %v", err)
	}
	if res.ExpiredCount != 2 || res.ReleasedCount != 2 || res.FailedReleaseCount != 0 {
		t.Fatalf("unexpected result: %+v", res)
	}

	if got := repo.byID[exp1].Status; got != StatusExpired {
		t.Errorf("exp1 expected EXPIRED, got %s", got)
	}
	if got := repo.byID[exp2].Status; got != StatusExpired {
		t.Errorf("exp2 expected EXPIRED, got %s", got)
	}
	if got := repo.byID[active].Status; got != StatusHeld {
		t.Errorf("active expected HELD, got %s", got)
	}
	if got := repo.byID[released].Status; got != StatusReleased {
		t.Errorf("released expected RELEASED, got %s", got)
	}
	if got := repo.byID[converted].Status; got != StatusConverted {
		t.Errorf("converted expected CONVERTED, got %s", got)
	}

	rem, _, remErr := store.GetRemaining(context.Background(), catID)
	if remErr != nil {
		t.Fatalf("GetRemaining: %v", remErr)
	}
	if rem != 95 {
		t.Fatalf("expected stock 95 (90+2+3), got %d", rem)
	}

	// Second sweep must be a no-op and not release stock again.
	res2, err := sweeper.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("second SweepOnce: %v", err)
	}
	if res2.ExpiredCount != 0 || res2.ReleasedCount != 0 {
		t.Fatalf("expected zero on second sweep, got %+v", res2)
	}
}

func TestSweeperSweepOnceRespectsBatchSize(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	eventID := uuid.New()
	catID := uuid.New()
	cat := catalog.TicketCategory{ID: catID, EventID: eventID, Quota: 100, PriceIDR: 100000}
	ev := catalog.Event{ID: eventID, Status: "PUBLISHED"}

	repo := newMemoryResvRepo(nowFn)
	for range 5 {
		id := uuid.New()
		repo.byID[id] = Reservation{
			ID:         id,
			UserID:     uuid.New(),
			EventID:    eventID,
			CategoryID: catID,
			Qty:        1,
			Status:     StatusHeld,
			ExpiresAt:  now.Add(-time.Minute),
		}
	}

	store := newMemoryStockStore()
	store.balances[catID] = 95
	sweeper := NewSweeper(repo, &fakeSweeperBeginner{}, newStubCatalog(ev, cat), store, newMemoryLocker(), time.Second, 2, slog.New(slog.NewTextHandler(io.Discard, nil)))
	sweeper.nowFn = nowFn

	r1, err := sweeper.SweepOnce(context.Background())
	if err != nil || r1.ExpiredCount != 2 {
		t.Fatalf("sweep 1 expected 2, got %+v err=%v", r1, err)
	}
	r2, err := sweeper.SweepOnce(context.Background())
	if err != nil || r2.ExpiredCount != 2 {
		t.Fatalf("sweep 2 expected 2, got %+v err=%v", r2, err)
	}
	r3, err := sweeper.SweepOnce(context.Background())
	if err != nil || r3.ExpiredCount != 1 {
		t.Fatalf("sweep 3 expected 1, got %+v err=%v", r3, err)
	}

	rem, _, remErr := store.GetRemaining(context.Background(), catID)
	if remErr != nil {
		t.Fatalf("GetRemaining: %v", remErr)
	}
	if rem != 100 {
		t.Fatalf("expected restored stock 100, got %d", rem)
	}
}

func TestSweeperSweepOnceDoesNotReleaseStockOnDBCommitError(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	eventID := uuid.New()
	catID := uuid.New()
	cat := catalog.TicketCategory{ID: catID, EventID: eventID, Quota: 100}
	ev := catalog.Event{ID: eventID, Status: "PUBLISHED"}

	repo := newMemoryResvRepo(nowFn)
	id := uuid.New()
	repo.byID[id] = Reservation{ID: id, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 3, Status: StatusHeld, ExpiresAt: now.Add(-time.Minute)}

	store := newMemoryStockStore()
	store.balances[catID] = 97
	beginner := &fakeSweeperBeginner{commitErr: errors.New("db commit failed")}

	sweeper := NewSweeper(repo, beginner, newStubCatalog(ev, cat), store, newMemoryLocker(), time.Second, 10, slog.New(slog.NewTextHandler(io.Discard, nil)))
	sweeper.nowFn = nowFn

	_, err := sweeper.SweepOnce(context.Background())
	if err == nil {
		t.Fatal("expected error on commit failure")
	}
	if store.releaseCalls != 0 {
		t.Fatalf("expected 0 redis release calls when DB commit failed, got %d", store.releaseCalls)
	}
	rem, _, remErr := store.GetRemaining(context.Background(), catID)
	if remErr != nil {
		t.Fatalf("GetRemaining: %v", remErr)
	}
	if rem != 97 {
		t.Fatalf("expected stock unchanged at 97, got %d", rem)
	}
}

func TestSweeperSweepOnceSingleRowRedisErrorContinuesBatch(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	eventID := uuid.New()
	catID := uuid.New()
	cat := catalog.TicketCategory{ID: catID, EventID: eventID, Quota: 100}
	ev := catalog.Event{ID: eventID, Status: "PUBLISHED"}

	repo := newMemoryResvRepo(nowFn)
	id1, id2, id3 := uuid.New(), uuid.New(), uuid.New()
	for _, id := range []uuid.UUID{id1, id2, id3} {
		repo.byID[id] = Reservation{ID: id, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 2, Status: StatusHeld, ExpiresAt: now.Add(-time.Minute)}
	}

	baseStore := newMemoryStockStore()
	baseStore.balances[catID] = 94
	failingStore := &failingReleaseOnceStore{
		memoryStockStore: baseStore,
		failID:           id2,
		err:              errors.New("redis timeout"),
	}

	sweeper := NewSweeper(repo, &fakeSweeperBeginner{}, newStubCatalog(ev, cat), failingStore, newMemoryLocker(), time.Second, 10, slog.New(slog.NewTextHandler(io.Discard, nil)))
	sweeper.nowFn = nowFn

	res, err := sweeper.SweepOnce(context.Background())
	if err != nil {
		t.Fatalf("expected batch to finish without fatal error, got %v", err)
	}
	if res.ExpiredCount != 3 || res.ReleasedCount != 2 || res.FailedReleaseCount != 1 {
		t.Fatalf("unexpected result: %+v", res)
	}

	rem, _, remErr := baseStore.GetRemaining(context.Background(), catID)
	if remErr != nil {
		t.Fatalf("GetRemaining: %v", remErr)
	}
	if rem != 98 {
		t.Fatalf("expected stock 98 (94 + 2 + 2), got %d", rem)
	}
}

func TestSweeperRunGracefulShutdown(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	eventID := uuid.New()
	catID := uuid.New()
	cat := catalog.TicketCategory{ID: catID, EventID: eventID, Quota: 50}
	ev := catalog.Event{ID: eventID, Status: "PUBLISHED"}

	repo := newMemoryResvRepo(nowFn)
	id := uuid.New()
	repo.byID[id] = Reservation{ID: id, UserID: uuid.New(), EventID: eventID, CategoryID: catID, Qty: 2, Status: StatusHeld, ExpiresAt: now.Add(-time.Minute)}

	store := newMemoryStockStore()
	store.balances[catID] = 48

	// Wrap stock store to signal when the first release happens without relying on arbitrary sleep.
	notified := make(chan struct{})
	var once sync.Once
	watched := &notifyStockStore{
		Store: store,
		onReleaseOnce: func() {
			once.Do(func() { close(notified) })
		},
	}

	sweeper := NewSweeper(repo, &fakeSweeperBeginner{}, newStubCatalog(ev, cat), watched, newMemoryLocker(), 10*time.Millisecond, 10, slog.New(slog.NewTextHandler(io.Discard, nil)))
	sweeper.nowFn = nowFn

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- sweeper.Run(ctx)
	}()

	select {
	case <-notified:
	case <-time.After(2 * time.Second):
		cancel()
		t.Fatal("timed out waiting for sweeper tick to process expired reservation")
	}

	cancel()

	select {
	case runErr := <-done:
		if runErr != nil {
			t.Fatalf("expected nil on graceful shutdown, got %v", runErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sweeper.Run did not stop promptly after context cancellation")
	}
}

type notifyStockStore struct {
	stock.Store
	onReleaseOnce func()
}

func (n *notifyStockStore) ReleaseOnce(ctx context.Context, catID, resvID uuid.UUID, qty, quota int32) (int32, bool, error) {
	rem, applied, err := n.Store.ReleaseOnce(ctx, catID, resvID, qty, quota)
	if n.onReleaseOnce != nil {
		n.onReleaseOnce()
	}
	return rem, applied, err
}
