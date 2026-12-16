package reservation

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
	reservationdb "github.com/rizzsv/warticket-flashsale/internal/reservation/db"
)

// TestConcurrent100UsersVs10Tickets verifies the core flash-sale invariant:
// 100 distinct goroutines racing behind a barrier for 10 tickets must yield
// exactly 10 successful HELD reservations, 90 ErrSoldOut rejections, and 0 remaining stock.
func TestConcurrent100UsersVs10Tickets(t *testing.T) {
	t.Parallel()

	const (
		totalUsers = 100
		totalStock = int32(10)
	)

	svc, repo, store, _, _, catID, fixedNow := newTestFixture(t, totalStock)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	var soldOut atomic.Int32
	var unexpected atomic.Int32

	wg.Add(totalUsers)
	for range totalUsers {
		userID := uuid.New()
		go func(uid uuid.UUID) {
			defer wg.Done()
			<-start
			detail, err := svc.Reserve(context.Background(), uid, catID, 1)
			switch {
			case err == nil:
				if detail.Status != StatusHeld || !detail.ExpiresAt.Equal(fixedNow.Add(10*time.Minute)) {
					unexpected.Add(1)
					return
				}
				succeeded.Add(1)
			case errors.Is(err, ErrSoldOut):
				soldOut.Add(1)
			default:
				unexpected.Add(1)
			}
		}(userID)
	}

	close(start)
	wg.Wait()

	if unexpected.Load() != 0 {
		t.Fatalf("unexpected errors during 100 vs 10 race: %d", unexpected.Load())
	}
	if succeeded.Load() != totalStock {
		t.Fatalf("expected exactly %d successes, got %d", totalStock, succeeded.Load())
	}
	if soldOut.Load() != totalUsers-totalStock {
		t.Fatalf("expected exactly %d ErrSoldOut, got %d", totalUsers-totalStock, soldOut.Load())
	}

	rem, ok, err := store.GetRemaining(context.Background(), catID)
	if err != nil || !ok || rem != 0 {
		t.Fatalf("expected final stock 0, got rem=%d ok=%v err=%v", rem, ok, err)
	}

	repo.mu.Lock()
	heldCount := len(repo.byID)
	uniqueOwners := make(map[uuid.UUID]struct{}, heldCount)
	for _, r := range repo.byID {
		if r.Status == StatusHeld {
			uniqueOwners[r.UserID] = struct{}{}
		}
	}
	repo.mu.Unlock()

	if heldCount != int(totalStock) || len(uniqueOwners) != int(totalStock) {
		t.Fatalf("expected %d distinct HELD rows in repo, got total=%d distinctOwners=%d",
			totalStock, heldCount, len(uniqueOwners))
	}
}

// TestConcurrentCancelAndSweepNoDoubleRelease ensures racing Cancel and Sweeper on the same
// expired HELD reservation transitions it once and releases stock exactly once.
func TestConcurrentCancelAndSweepNoDoubleRelease(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	evID := uuid.New()
	catID := uuid.New()
	userID := uuid.New()
	resvID := uuid.New()

	cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 50, PriceIDR: 200000}
	ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: now.Add(-time.Hour), SaleEndsAt: now.Add(time.Hour)}
	catLookup := newStubCatalog(ev, cat)

	repo := newMemoryResvRepo(nowFn)
	repo.byID[resvID] = Reservation{
		ID:         resvID,
		UserID:     userID,
		EventID:    evID,
		CategoryID: catID,
		Qty:        4,
		Status:     StatusHeld,
		ExpiresAt:  now.Add(-time.Minute),
	}

	store := newMemoryStockStore()
	store.balances[catID] = 46
	locker := newMemoryLocker()

	svc := NewService(repo, catLookup, store, locker, 10*time.Minute, discardResvLogger())
	svc.nowFn = nowFn

	sweeper := NewSweeper(repo, &fakeSweeperBeginner{}, catLookup, store, locker, time.Second, 100, discardResvLogger())
	sweeper.nowFn = nowFn

	const racers = 20
	start := make(chan struct{})
	var wg sync.WaitGroup
	var unexpected atomic.Int32
	wg.Add(racers)
	for i := range racers {
		go func(idx int) {
			defer wg.Done()
			<-start
			if idx%2 == 0 {
				if _, cErr := svc.Cancel(context.Background(), userID, resvID); cErr != nil && !errors.Is(cErr, ErrInvalidTransition) {
					unexpected.Add(1)
				}
			} else {
				if _, sErr := sweeper.SweepOnce(context.Background()); sErr != nil {
					unexpected.Add(1)
				}
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if unexpected.Load() != 0 {
		t.Fatalf("unexpected errors during cancel vs sweep race: %d", unexpected.Load())
	}

	got, err := repo.GetByID(context.Background(), resvID)
	if err != nil {
		t.Fatalf("GetByID: %v", err)
	}
	if got.Status != StatusReleased && got.Status != StatusExpired {
		t.Fatalf("expected terminal RELEASED or EXPIRED, got %s", got.Status)
	}

	rem, _, err := store.GetRemaining(context.Background(), catID)
	if err != nil {
		t.Fatalf("GetRemaining: %v", err)
	}
	if rem != 50 {
		t.Fatalf("expected stock restored exactly once to 50, got %d", rem)
	}
}

type errorLocker struct {
	*memoryLocker
	acquireErr error
	releaseErr error
	setTTLErr  error
	delTTLErr  error
}

func (e *errorLocker) Acquire(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	if e.acquireErr != nil {
		return false, e.acquireErr
	}
	return e.memoryLocker.Acquire(ctx, key, token, ttl)
}

func (e *errorLocker) Release(ctx context.Context, key, token string) error {
	if e.releaseErr != nil {
		return e.releaseErr
	}
	return e.memoryLocker.Release(ctx, key, token)
}

func (e *errorLocker) SetReservationTTLKey(ctx context.Context, id uuid.UUID, ttl time.Duration) error {
	if e.setTTLErr != nil {
		return e.setTTLErr
	}
	return e.memoryLocker.SetReservationTTLKey(ctx, id, ttl)
}

func (e *errorLocker) DeleteReservationTTLKey(ctx context.Context, id uuid.UUID) error {
	if e.delTTLErr != nil {
		return e.delTTLErr
	}
	return e.memoryLocker.DeleteReservationTTLKey(ctx, id)
}

type errorStockStore struct {
	*memoryStockStore
	warmErr        error
	reserveErr     error
	releaseErr     error
	releaseOnceErr error
}

func (e *errorStockStore) WarmUp(ctx context.Context, catID uuid.UUID, avail int32) (bool, error) {
	if e.warmErr != nil {
		return false, e.warmErr
	}
	return e.memoryStockStore.WarmUp(ctx, catID, avail)
}

func (e *errorStockStore) Reserve(ctx context.Context, catID uuid.UUID, qty int32) (int32, error) {
	if e.reserveErr != nil {
		return 0, e.reserveErr
	}
	return e.memoryStockStore.Reserve(ctx, catID, qty)
}

func (e *errorStockStore) Release(ctx context.Context, catID uuid.UUID, qty, quota int32) (int32, error) {
	if e.releaseErr != nil {
		return 0, e.releaseErr
	}
	return e.memoryStockStore.Release(ctx, catID, qty, quota)
}

func (e *errorStockStore) ReleaseOnce(ctx context.Context, catID, resvID uuid.UUID, qty, quota int32) (int32, bool, error) {
	if e.releaseOnceErr != nil {
		return 0, false, e.releaseOnceErr
	}
	return e.memoryStockStore.ReleaseOnce(ctx, catID, resvID, qty, quota)
}

type failingSweeperRepo struct {
	*memoryResvRepo
	listErr error
	markErr error
}

func (f *failingSweeperRepo) ListExpiredForUpdate(ctx context.Context, now time.Time, limit int32) ([]Reservation, error) {
	if f.listErr != nil {
		return nil, f.listErr
	}
	return f.memoryResvRepo.ListExpiredForUpdate(ctx, now, limit)
}

func (f *failingSweeperRepo) MarkExpired(ctx context.Context, id uuid.UUID) (Reservation, error) {
	if f.markErr != nil {
		return Reservation{}, f.markErr
	}
	return f.memoryResvRepo.MarkExpired(ctx, id)
}

func (f *failingSweeperRepo) WithTx(_ pgx.Tx) Repository {
	return f
}

func TestReservationServiceEdgeCasesTableDriven(t *testing.T) {
	t.Parallel()

	fixedNow := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return fixedNow }

	t.Run("lazy warmup on missing redis stock key succeeds", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 15, Sold: 5, PriceIDR: 100000}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}

		store := newMemoryStockStore() // Intentionally empty -> ErrStockNotInitialized on first Reserve
		repo := newMemoryResvRepo(nowFn)
		svc := NewService(repo, newStubCatalog(ev, cat), store, newMemoryLocker(), 0, nil)
		svc.nowFn = nowFn

		detail, err := svc.Reserve(context.Background(), uuid.New(), catID, 2)
		if err != nil {
			t.Fatalf("expected lazy warmup reserve to succeed, got %v", err)
		}
		if detail.Qty != 2 || detail.TotalIDR != 200000 {
			t.Fatalf("unexpected detail: %+v", detail)
		}
		rem, ok, err := store.GetRemaining(context.Background(), catID)
		if err != nil || !ok || rem != 8 {
			t.Fatalf("expected remaining 8 (15-5-2), got rem=%d ok=%v err=%v", rem, ok, err)
		}
	})

	// Conflict C8: with reconciliation wired in, the warm-up uses quota − sold − HELD − PENDING_PAYMENT.
	t.Run("lazy warmup uses the expected stock when configured", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 15, Sold: 5, PriceIDR: 100000}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}

		var asked uuid.UUID
		expected := func(_ context.Context, id uuid.UUID) (int32, error) {
			asked = id
			return 4, nil // 15 − 5 sold − 6 held/pending elsewhere
		}
		store := newMemoryStockStore()
		svc := NewService(newMemoryResvRepo(nowFn), newStubCatalog(ev, cat), store, newMemoryLocker(), time.Minute,
			discardResvLogger(), WithExpectedStock(expected))
		svc.nowFn = nowFn

		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 3); err != nil {
			t.Fatalf("reserve: %v", err)
		}
		rem, ok, err := store.GetRemaining(context.Background(), catID)
		if asked != catID || err != nil || !ok || rem != 1 {
			t.Fatalf("remaining = %d (ok=%v err=%v asked=%s), want 4-3 = 1", rem, ok, err, asked)
		}
		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 2); !errors.Is(err, ErrSoldOut) {
			t.Fatalf("quota − sold would allow this; expected stock must not: %v", err)
		}
	})

	t.Run("lazy warmup expected stock error bubbles up", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 10}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}
		store := newMemoryStockStore()
		svc := NewService(newMemoryResvRepo(nowFn), newStubCatalog(ev, cat), store, newMemoryLocker(), time.Minute,
			discardResvLogger(), WithExpectedStock(func(context.Context, uuid.UUID) (int32, error) {
				return 0, errors.New("db down")
			}))
		svc.nowFn = nowFn
		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 1); err == nil {
			t.Fatal("expected error")
		}
		if _, ok, err := store.GetRemaining(context.Background(), catID); err != nil || ok {
			t.Fatalf("no key may be written when the expected stock is unknown (ok=%v err=%v)", ok, err)
		}
	})

	t.Run("lazy warmup error bubbles up", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 10}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}

		store := &errorStockStore{memoryStockStore: newMemoryStockStore(), warmErr: errors.New("redis down")}
		svc := NewService(newMemoryResvRepo(nowFn), newStubCatalog(ev, cat), store, newMemoryLocker(), time.Minute, discardResvLogger())
		svc.nowFn = nowFn

		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 1); err == nil {
			t.Fatal("expected warmup error")
		}
	})

	t.Run("unknown category returns ErrNotFound", func(t *testing.T) {
		svc, _, _, _, _, _, _ := newTestFixture(t, 10)
		if _, err := svc.Reserve(context.Background(), uuid.New(), uuid.New(), 1); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("lock acquire redis failure fails closed", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 10}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}
		locker := &errorLocker{memoryLocker: newMemoryLocker(), acquireErr: errors.New("redis timeout")}
		svc := NewService(newMemoryResvRepo(nowFn), newStubCatalog(ev, cat), newMemoryStockStore(), locker, time.Minute, discardResvLogger())
		svc.nowFn = nowFn

		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 1); err == nil {
			t.Fatal("expected lock acquire error")
		}
	})

	t.Run("non-fatal lock release and ttl key warnings do not fail reserve", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 10, PriceIDR: 50000}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}
		store := newMemoryStockStore()
		store.balances[catID] = 10
		locker := &errorLocker{
			memoryLocker: newMemoryLocker(),
			releaseErr:   errors.New("unlock blip"),
			setTTLErr:    errors.New("ttl blip"),
			delTTLErr:    errors.New("del ttl blip"),
		}
		svc := NewService(newMemoryResvRepo(nowFn), newStubCatalog(ev, cat), store, locker, time.Minute, discardResvLogger())
		svc.nowFn = nowFn

		userID := uuid.New()
		detail, err := svc.Reserve(context.Background(), userID, catID, 1)
		if err != nil {
			t.Fatalf("expected Reserve to succeed despite best-effort cleanup warnings, got %v", err)
		}
		if _, err := svc.Cancel(context.Background(), userID, detail.ID); err != nil {
			t.Fatalf("expected Cancel to succeed despite ttl delete warning, got %v", err)
		}
	})

	t.Run("db insert failure with compensating release error still returns db error", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 10}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}
		baseStore := newMemoryStockStore()
		baseStore.balances[catID] = 10
		store := &errorStockStore{memoryStockStore: baseStore, releaseErr: errors.New("redis write fail")}
		repo := newMemoryResvRepo(nowFn)
		repo.createErr = errors.New("postgres disk full")

		svc := NewService(repo, newStubCatalog(ev, cat), store, newMemoryLocker(), time.Minute, discardResvLogger())
		svc.nowFn = nowFn

		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 1); err == nil {
			t.Fatal("expected db error to propagate")
		}
	})

	t.Run("cancel returns ErrInvalidTransition when row raced to non-HELD", func(t *testing.T) {
		svc, repo, _, _, _, catID, _ := newTestFixture(t, 10)
		userID := uuid.New()
		detail, err := svc.Reserve(context.Background(), userID, catID, 2)
		if err != nil {
			t.Fatalf("Reserve: %v", err)
		}
		repo.releaseErr = ErrNotFound
		if _, err := svc.Cancel(context.Background(), userID, detail.ID); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("expected ErrInvalidTransition, got %v", err)
		}
	})

	t.Run("cancel succeeds in DB even if ReleaseOnce returns redis error", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		cat := catalog.TicketCategory{ID: catID, EventID: evID, Quota: 10, PriceIDR: 50000}
		ev := catalog.Event{ID: evID, Status: "PUBLISHED", SaleStartsAt: fixedNow.Add(-time.Hour), SaleEndsAt: fixedNow.Add(time.Hour)}
		baseStore := newMemoryStockStore()
		baseStore.balances[catID] = 10
		store := &errorStockStore{memoryStockStore: baseStore, releaseOnceErr: errors.New("redis unavailable")}
		svc := NewService(newMemoryResvRepo(nowFn), newStubCatalog(ev, cat), store, newMemoryLocker(), time.Minute, discardResvLogger())
		svc.nowFn = nowFn

		userID := uuid.New()
		detail, err := svc.Reserve(context.Background(), userID, catID, 1)
		if err != nil {
			t.Fatalf("Reserve: %v", err)
		}
		canceled, err := svc.Cancel(context.Background(), userID, detail.ID)
		if err != nil {
			t.Fatalf("Cancel should return DB state even if Redis release logged an error: %v", err)
		}
		if canceled.Status != StatusReleased {
			t.Fatalf("expected RELEASED, got %s", canceled.Status)
		}
	})

	t.Run("GetByID returns ErrNotFound for missing reservation", func(t *testing.T) {
		svc, _, _, _, _, _, _ := newTestFixture(t, 10)
		if _, err := svc.GetByID(context.Background(), uuid.New(), uuid.New()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
	})

	t.Run("HoldTTLKey and mapReservation format values correctly", func(t *testing.T) {
		id := uuid.New()
		if got := HoldTTLKey(id); got != "resv:"+id.String() {
			t.Fatalf("unexpected HoldTTLKey: %q", got)
		}
		relTime := fixedNow.Add(time.Minute)
		mapped := mapReservation(reservationdb.Reservation{
			ID:         id,
			Status:     string(StatusExpired),
			ExpiresAt:  fixedNow,
			ReleasedAt: pgtype.Timestamptz{Time: relTime, Valid: true},
			CreatedAt:  fixedNow,
			UpdatedAt:  fixedNow,
		})
		if mapped.Status != StatusExpired || mapped.ReleasedAt == nil || !mapped.ReleasedAt.Equal(relTime) {
			t.Fatalf("unexpected mapped reservation: %+v", mapped)
		}
	})
}

func TestSweeperEdgeCasesTableDriven(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 12, 15, 12, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return now }

	t.Run("defaults interval, batchSize, and logger when zero/nil", func(t *testing.T) {
		sw := NewSweeper(newMemoryResvRepo(nowFn), &fakeSweeperBeginner{}, &stubCatalogLookup{}, newMemoryStockStore(), nil, 0, 0, nil)
		if sw.interval != defaultSweeperInterval || sw.batchSize != defaultSweeperBatchSize || sw.log == nil {
			t.Fatalf("expected defaults, got interval=%s batch=%d log=%v", sw.interval, sw.batchSize, sw.log)
		}
	})

	t.Run("list error rolls back without touching stock", func(t *testing.T) {
		repo := &failingSweeperRepo{memoryResvRepo: newMemoryResvRepo(nowFn), listErr: errors.New("db timeout")}
		sw := NewSweeper(repo, &fakeSweeperBeginner{}, &stubCatalogLookup{}, newMemoryStockStore(), nil, time.Second, 10, discardResvLogger())
		if _, err := sw.SweepOnce(context.Background()); err == nil {
			t.Fatal("expected error from ListExpiredForUpdate")
		}
	})

	t.Run("mark expired error aborts tx and skips ErrNotFound gracefully", func(t *testing.T) {
		evID, catID := uuid.New(), uuid.New()
		base := newMemoryResvRepo(nowFn)
		rid := uuid.New()
		base.byID[rid] = Reservation{ID: rid, UserID: uuid.New(), EventID: evID, CategoryID: catID, Qty: 1, Status: StatusHeld, ExpiresAt: now.Add(-time.Minute)}

		// ErrNotFound skipped -> 0 expired
		repoSkip := &failingSweeperRepo{memoryResvRepo: base, markErr: ErrNotFound}
		swSkip := NewSweeper(repoSkip, &fakeSweeperBeginner{}, &stubCatalogLookup{}, newMemoryStockStore(), nil, time.Second, 10, discardResvLogger())
		swSkip.nowFn = nowFn
		res, err := swSkip.SweepOnce(context.Background())
		if err != nil || res.ExpiredCount != 0 {
			t.Fatalf("expected skip on ErrNotFound, got %+v err=%v", res, err)
		}

		// Unexpected DB error fails tx
		repoFail := &failingSweeperRepo{memoryResvRepo: base, markErr: errors.New("deadlock")}
		swFail := NewSweeper(repoFail, &fakeSweeperBeginner{}, &stubCatalogLookup{}, newMemoryStockStore(), nil, time.Second, 10, discardResvLogger())
		swFail.nowFn = nowFn
		if _, err := swFail.SweepOnce(context.Background()); err == nil {
			t.Fatal("expected error when MarkExpired fails")
		}
	})

	t.Run("missing category during release increments FailedReleaseCount", func(t *testing.T) {
		base := newMemoryResvRepo(nowFn)
		rid := uuid.New()
		base.byID[rid] = Reservation{ID: rid, UserID: uuid.New(), EventID: uuid.New(), CategoryID: uuid.New(), Qty: 1, Status: StatusHeld, ExpiresAt: now.Add(-time.Minute)}

		sw := NewSweeper(base, &fakeSweeperBeginner{}, &stubCatalogLookup{cats: map[uuid.UUID]catalog.TicketCategory{}}, newMemoryStockStore(), nil, time.Second, 10, discardResvLogger())
		sw.nowFn = nowFn
		res, err := sw.SweepOnce(context.Background())
		if err != nil {
			t.Fatalf("SweepOnce: %v", err)
		}
		if res.ExpiredCount != 1 || res.FailedReleaseCount != 1 || res.ReleasedCount != 0 {
			t.Fatalf("unexpected sweep result: %+v", res)
		}
	})
}

type stubResvService struct {
	reserveFn func(ctx context.Context, userID, catID uuid.UUID, qty int32) (Detail, error)
	getFn     func(ctx context.Context, userID, id uuid.UUID) (Detail, error)
	cancelFn  func(ctx context.Context, userID, id uuid.UUID) (Detail, error)
}

func (s *stubResvService) Reserve(ctx context.Context, userID, catID uuid.UUID, qty int32) (Detail, error) {
	return s.reserveFn(ctx, userID, catID, qty)
}

func (s *stubResvService) GetByID(ctx context.Context, userID, id uuid.UUID) (Detail, error) {
	return s.getFn(ctx, userID, id)
}

func (s *stubResvService) Cancel(ctx context.Context, userID, id uuid.UUID) (Detail, error) {
	return s.cancelFn(ctx, userID, id)
}

func TestReservationHandlerErrorMappingTableDriven(t *testing.T) {
	t.Parallel()

	catID := uuid.New()
	resvID := uuid.New()
	userID := uuid.New()

	tests := []struct {
		name       string
		method     string
		target     string
		body       string
		withAuth   bool
		svcErr     error
		wantStatus int
		wantCode   string
	}{
		{name: "POST missing auth context -> 401", method: http.MethodPost, target: "/v1/reservations", body: `{}`, withAuth: false, wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHORIZED"},
		{name: "GET missing auth context -> 401", method: http.MethodGet, target: "/v1/reservations/" + resvID.String(), withAuth: false, wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHORIZED"},
		{name: "DELETE missing auth context -> 401", method: http.MethodDelete, target: "/v1/reservations/" + resvID.String(), withAuth: false, wantStatus: http.StatusUnauthorized, wantCode: "UNAUTHORIZED"},
		{name: "POST invalid JSON -> 400", method: http.MethodPost, target: "/v1/reservations", body: `{bad`, withAuth: true, wantStatus: http.StatusBadRequest, wantCode: "INVALID_REQUEST"},
		{name: "GET invalid UUID -> 400", method: http.MethodGet, target: "/v1/reservations/not-uuid", withAuth: true, wantStatus: http.StatusBadRequest, wantCode: "INVALID_RESERVATION_ID"},
		{name: "DELETE invalid UUID -> 400", method: http.MethodDelete, target: "/v1/reservations/not-uuid", withAuth: true, wantStatus: http.StatusBadRequest, wantCode: "INVALID_RESERVATION_ID"},
		{name: "ErrInvalidQty -> 422", method: http.MethodPost, target: "/v1/reservations", body: `{"category_id":"` + catID.String() + `","qty":1}`, withAuth: true, svcErr: ErrInvalidQty, wantStatus: http.StatusUnprocessableEntity, wantCode: "INVALID_QUANTITY"},
		{name: "ErrNotFound -> 404", method: http.MethodGet, target: "/v1/reservations/" + resvID.String(), withAuth: true, svcErr: ErrNotFound, wantStatus: http.StatusNotFound, wantCode: "NOT_FOUND"},
		{name: "ErrForbidden -> 403", method: http.MethodDelete, target: "/v1/reservations/" + resvID.String(), withAuth: true, svcErr: ErrForbidden, wantStatus: http.StatusForbidden, wantCode: "FORBIDDEN"},
		{name: "ErrSoldOut -> 409 SOLD_OUT", method: http.MethodPost, target: "/v1/reservations", body: `{"category_id":"` + catID.String() + `","qty":1}`, withAuth: true, svcErr: ErrSoldOut, wantStatus: http.StatusConflict, wantCode: "SOLD_OUT"},
		{name: "ErrAlreadyHeld -> 409 ALREADY_RESERVED", method: http.MethodPost, target: "/v1/reservations", body: `{"category_id":"` + catID.String() + `","qty":1}`, withAuth: true, svcErr: ErrAlreadyHeld, wantStatus: http.StatusConflict, wantCode: "ALREADY_RESERVED"},
		{name: "ErrReservationInProgress -> 409 RESERVATION_IN_PROGRESS", method: http.MethodPost, target: "/v1/reservations", body: `{"category_id":"` + catID.String() + `","qty":1}`, withAuth: true, svcErr: ErrReservationInProgress, wantStatus: http.StatusConflict, wantCode: "RESERVATION_IN_PROGRESS"},
		{name: "ErrEventNotOnSale -> 409 EVENT_NOT_ON_SALE", method: http.MethodPost, target: "/v1/reservations", body: `{"category_id":"` + catID.String() + `","qty":1}`, withAuth: true, svcErr: ErrEventNotOnSale, wantStatus: http.StatusConflict, wantCode: "EVENT_NOT_ON_SALE"},
		{name: "ErrInvalidTransition -> 409 INVALID_STATE", method: http.MethodDelete, target: "/v1/reservations/" + resvID.String(), withAuth: true, svcErr: ErrInvalidTransition, wantStatus: http.StatusConflict, wantCode: "INVALID_STATE"},
		{name: "unexpected error -> 500 hides internals", method: http.MethodPost, target: "/v1/reservations", body: `{"category_id":"` + catID.String() + `","qty":1}`, withAuth: true, svcErr: errors.New("pg: password leaked"), wantStatus: http.StatusInternalServerError, wantCode: "INTERNAL_ERROR"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			svc := &stubResvService{
				reserveFn: func(_ context.Context, _, _ uuid.UUID, _ int32) (Detail, error) { return Detail{}, tc.svcErr },
				getFn:     func(_ context.Context, _, _ uuid.UUID) (Detail, error) { return Detail{}, tc.svcErr },
				cancelFn:  func(_ context.Context, _, _ uuid.UUID) (Detail, error) { return Detail{}, tc.svcErr },
			}
			r := chi.NewRouter()
			NewHandler(svc, nil).RegisterRoutes(r, nil)

			req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			if tc.withAuth {
				req = req.WithContext(auth.WithUser(req.Context(), auth.Identity{UserID: userID, Role: auth.RoleUser}))
			}
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d (body: %s)", tc.wantStatus, rec.Code, rec.Body.String())
			}
			var env httpx.ErrorEnvelope
			if err := json.NewDecoder(rec.Body).Decode(&env); err != nil {
				t.Fatalf("decode error envelope: %v", err)
			}
			if env.Error.Code != tc.wantCode {
				t.Fatalf("expected error code %q, got %q", tc.wantCode, env.Error.Code)
			}
			if strings.Contains(env.Error.Message, "password") {
				t.Fatalf("internal error leaked sensitive text: %q", env.Error.Message)
			}
		})
	}
}
