package reservation

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

type memoryResvRepo struct {
	mu          sync.Mutex
	byID        map[uuid.UUID]Reservation
	createErr   error
	releaseErr  error
	nowFn       func() time.Time
	createCalls int
}

func newMemoryResvRepo(nowFn func() time.Time) *memoryResvRepo {
	return &memoryResvRepo{
		byID:  make(map[uuid.UUID]Reservation),
		nowFn: nowFn,
	}
}

func (r *memoryResvRepo) Create(_ context.Context, in CreateInput) (Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.createCalls++
	if r.createErr != nil {
		return Reservation{}, r.createErr
	}
	for _, existing := range r.byID {
		if existing.UserID == in.UserID && existing.EventID == in.EventID && existing.Status == StatusHeld {
			return Reservation{}, ErrAlreadyHeld
		}
	}
	now := r.nowFn().UTC()
	res := Reservation{
		ID:         in.ID,
		UserID:     in.UserID,
		EventID:    in.EventID,
		CategoryID: in.CategoryID,
		Qty:        in.Qty,
		Status:     StatusHeld,
		ExpiresAt:  in.ExpiresAt.UTC(),
		CreatedAt:  now,
		UpdatedAt:  now,
	}
	r.byID[res.ID] = res
	return res, nil
}

func (r *memoryResvRepo) GetByID(_ context.Context, id uuid.UUID) (Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.byID[id]
	if !ok {
		return Reservation{}, ErrNotFound
	}
	return res, nil
}

func (r *memoryResvRepo) GetActiveByUserAndEvent(_ context.Context, userID, eventID uuid.UUID) (Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.nowFn().UTC()
	for _, res := range r.byID {
		if res.UserID == userID && res.EventID == eventID && res.Status == StatusHeld && res.ExpiresAt.After(now) {
			return res, nil
		}
	}
	return Reservation{}, ErrNotFound
}

func (r *memoryResvRepo) ReleaseByIDAndUser(_ context.Context, id, userID uuid.UUID) (Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.releaseErr != nil {
		return Reservation{}, r.releaseErr
	}
	res, ok := r.byID[id]
	if !ok || res.UserID != userID || res.Status != StatusHeld {
		return Reservation{}, ErrNotFound
	}
	now := r.nowFn().UTC()
	res.Status = StatusReleased
	res.ReleasedAt = &now
	res.UpdatedAt = now
	r.byID[id] = res
	return res, nil
}

func (r *memoryResvRepo) ListExpiredForUpdate(_ context.Context, now time.Time, limit int32) ([]Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Reservation, 0)
	for _, res := range r.byID {
		if res.Status == StatusHeld && res.ExpiresAt.Before(now.UTC()) {
			out = append(out, res)
			if limit > 0 && len(out) >= int(limit) {
				break
			}
		}
	}
	return out, nil
}

func (r *memoryResvRepo) MarkExpired(_ context.Context, id uuid.UUID) (Reservation, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	res, ok := r.byID[id]
	if !ok || res.Status != StatusHeld {
		return Reservation{}, ErrNotFound
	}
	now := r.nowFn().UTC()
	res.Status = StatusExpired
	res.ReleasedAt = &now
	res.UpdatedAt = now
	r.byID[id] = res
	return res, nil
}

func (r *memoryResvRepo) WithTx(_ pgx.Tx) Repository {
	return r
}

type memoryStockStore struct {
	mu           sync.Mutex
	balances     map[uuid.UUID]int32
	releasedIDs  map[uuid.UUID]bool
	releaseCalls int
}

func newMemoryStockStore() *memoryStockStore {
	return &memoryStockStore{
		balances:    make(map[uuid.UUID]int32),
		releasedIDs: make(map[uuid.UUID]bool),
	}
}

func (s *memoryStockStore) WarmUp(_ context.Context, categoryID uuid.UUID, available int32) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.balances[categoryID]; exists {
		return false, nil
	}
	s.balances[categoryID] = available
	return true, nil
}

func (s *memoryStockStore) Reserve(_ context.Context, categoryID uuid.UUID, qty int32) (int32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, ok := s.balances[categoryID]
	if !ok {
		return 0, stock.ErrStockNotInitialized
	}
	if cur < qty {
		return 0, stock.ErrSoldOut
	}
	cur -= qty
	s.balances[categoryID] = cur
	return cur, nil
}

func (s *memoryStockStore) Release(_ context.Context, categoryID uuid.UUID, qty, quota int32) (int32, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.releaseCalls++
	cur, ok := s.balances[categoryID]
	if !ok {
		return 0, stock.ErrStockNotInitialized
	}
	next := min(cur+qty, quota)
	s.balances[categoryID] = next
	return next, nil
}

func (s *memoryStockStore) ReleaseOnce(_ context.Context, categoryID, reservationID uuid.UUID, qty, quota int32) (int32, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.releasedIDs[reservationID] {
		return 0, false, nil
	}
	cur, ok := s.balances[categoryID]
	if !ok {
		return 0, false, stock.ErrStockNotInitialized
	}
	s.releasedIDs[reservationID] = true
	s.releaseCalls++
	next := min(cur+qty, quota)
	s.balances[categoryID] = next
	return next, true, nil
}

func (s *memoryStockStore) GetRemaining(_ context.Context, categoryID uuid.UUID) (int32, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.balances[categoryID]
	return v, ok, nil
}

type memoryLocker struct {
	mu      sync.Mutex
	locks   map[string]string
	ttlKeys map[uuid.UUID]time.Duration
}

func newMemoryLocker() *memoryLocker {
	return &memoryLocker{
		locks:   make(map[string]string),
		ttlKeys: make(map[uuid.UUID]time.Duration),
	}
}

func (l *memoryLocker) Acquire(_ context.Context, key, token string, _ time.Duration) (bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, exists := l.locks[key]; exists {
		return false, nil
	}
	l.locks[key] = token
	return true, nil
}

func (l *memoryLocker) Release(_ context.Context, key, token string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.locks[key] == token {
		delete(l.locks, key)
	}
	return nil
}

func (l *memoryLocker) SetReservationTTLKey(_ context.Context, id uuid.UUID, ttl time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ttlKeys[id] = ttl
	return nil
}

func (l *memoryLocker) DeleteReservationTTLKey(_ context.Context, id uuid.UUID) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.ttlKeys, id)
	return nil
}

type stubCatalogLookup struct {
	events map[uuid.UUID]catalog.Event
	cats   map[uuid.UUID]catalog.TicketCategory
}

func (c *stubCatalogLookup) GetCategoryByID(_ context.Context, id uuid.UUID) (catalog.TicketCategory, error) {
	cat, ok := c.cats[id]
	if !ok {
		return catalog.TicketCategory{}, catalog.ErrNotFound
	}
	return cat, nil
}

func (c *stubCatalogLookup) GetEventByID(_ context.Context, id uuid.UUID) (catalog.Event, error) {
	ev, ok := c.events[id]
	if !ok {
		return catalog.Event{}, catalog.ErrNotFound
	}
	return ev, nil
}

func discardResvLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func newTestFixture(t *testing.T, quota int32) (*Service, *memoryResvRepo, *memoryStockStore, *memoryLocker, uuid.UUID, uuid.UUID, time.Time) {
	t.Helper()
	fixedNow := time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC)
	nowFn := func() time.Time { return fixedNow }

	evID := uuid.New()
	catID := uuid.New()
	catLookup := &stubCatalogLookup{
		events: map[uuid.UUID]catalog.Event{
			evID: {
				ID:           evID,
				Name:         "Flash Concert",
				Venue:        "GBK",
				StartsAt:     fixedNow.Add(48 * time.Hour),
				SaleStartsAt: fixedNow.Add(-1 * time.Hour),
				SaleEndsAt:   fixedNow.Add(24 * time.Hour),
				Status:       "PUBLISHED",
			},
		},
		cats: map[uuid.UUID]catalog.TicketCategory{
			catID: {
				ID:       catID,
				EventID:  evID,
				Name:     "Festival",
				PriceIDR: 500000,
				Quota:    quota,
				Sold:     0,
			},
		},
	}

	repo := newMemoryResvRepo(nowFn)
	st := newMemoryStockStore()
	st.balances[catID] = quota
	locker := newMemoryLocker()

	svc := NewService(repo, catLookup, st, locker, 10*time.Minute, discardResvLogger())
	svc.nowFn = nowFn
	return svc, repo, st, locker, evID, catID, fixedNow
}

func TestCanTransition(t *testing.T) {
	tests := []struct {
		from Status
		to   Status
		want bool
	}{
		{StatusHeld, StatusConverted, true},
		{StatusHeld, StatusReleased, true},
		{StatusHeld, StatusExpired, true},
		{StatusHeld, StatusHeld, false},
		{StatusConverted, StatusReleased, false},
		{StatusReleased, StatusHeld, false},
		{StatusExpired, StatusConverted, false},
		{StatusExpired, StatusReleased, false},
	}
	for _, tc := range tests {
		if got := CanTransition(tc.from, tc.to); got != tc.want {
			t.Errorf("CanTransition(%s, %s) = %v, want %v", tc.from, tc.to, got, tc.want)
		}
	}
}

func TestServiceReserveScenarios(t *testing.T) {
	t.Run("success decrements stock and sets 10m UTC expiry", func(t *testing.T) {
		svc, _, st, locker, _, catID, fixedNow := newTestFixture(t, 10)
		userID := uuid.New()

		detail, err := svc.Reserve(context.Background(), userID, catID, 2)
		if err != nil {
			t.Fatalf("reserve failed: %v", err)
		}
		if detail.Status != StatusHeld || detail.Qty != 2 || detail.TotalIDR != 1000000 {
			t.Fatalf("unexpected detail: %+v", detail)
		}
		wantExp := fixedNow.Add(10 * time.Minute)
		if !detail.ExpiresAt.Equal(wantExp) {
			t.Fatalf("expected expires_at %s, got %s", wantExp, detail.ExpiresAt)
		}
		rem, _, err := st.GetRemaining(context.Background(), catID)
		if err != nil || rem != 8 {
			t.Fatalf("expected remaining stock 8, got %d (err=%v)", rem, err)
		}
		if locker.ttlKeys[detail.ID] != 10*time.Minute {
			t.Fatalf("expected resv TTL key 10m, got %s", locker.ttlKeys[detail.ID])
		}
	})

	t.Run("rejects qty > 4 and qty <= 0", func(t *testing.T) {
		svc, _, _, _, _, catID, _ := newTestFixture(t, 10)
		for _, badQty := range []int32{0, -1, 5, 10} {
			if _, err := svc.Reserve(context.Background(), uuid.New(), catID, badQty); !errors.Is(err, ErrInvalidQty) {
				t.Fatalf("qty %d: expected ErrInvalidQty, got %v", badQty, err)
			}
		}
	})

	t.Run("returns ErrSoldOut when stock exhausted", func(t *testing.T) {
		svc, _, st, _, _, catID, _ := newTestFixture(t, 10)
		st.balances[catID] = 1
		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 2); !errors.Is(err, ErrSoldOut) {
			t.Fatalf("expected ErrSoldOut, got %v", err)
		}
	})

	t.Run("rejects duplicate active reservation for same user and event", func(t *testing.T) {
		svc, _, _, _, _, catID, _ := newTestFixture(t, 10)
		userID := uuid.New()
		if _, err := svc.Reserve(context.Background(), userID, catID, 1); err != nil {
			t.Fatalf("first reserve: %v", err)
		}
		if _, err := svc.Reserve(context.Background(), userID, catID, 1); !errors.Is(err, ErrAlreadyHeld) {
			t.Fatalf("expected ErrAlreadyHeld, got %v", err)
		}
	})

	t.Run("compensates redis stock when postgres insert fails", func(t *testing.T) {
		svc, repo, st, _, _, catID, _ := newTestFixture(t, 10)
		repo.createErr = errors.New("postgres disk full")

		if _, err := svc.Reserve(context.Background(), uuid.New(), catID, 3); err == nil {
			t.Fatal("expected db insert error")
		}
		if st.releaseCalls != 1 {
			t.Fatalf("expected 1 compensating release call, got %d", st.releaseCalls)
		}
		rem, _, err := st.GetRemaining(context.Background(), catID)
		if err != nil || rem != 10 {
			t.Fatalf("expected stock fully restored to 10 after compensation, got %d (err=%v)", rem, err)
		}
	})

	t.Run("cancel returns stock and blocks non-owner and double cancel", func(t *testing.T) {
		svc, _, st, _, _, catID, _ := newTestFixture(t, 10)
		owner := uuid.New()
		other := uuid.New()

		held, err := svc.Reserve(context.Background(), owner, catID, 2)
		if err != nil {
			t.Fatalf("reserve: %v", err)
		}

		// Non-owner rejected with ErrForbidden
		if _, err := svc.GetByID(context.Background(), other, held.ID); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected ErrForbidden on GetByID by non-owner, got %v", err)
		}
		if _, err := svc.Cancel(context.Background(), other, held.ID); !errors.Is(err, ErrForbidden) {
			t.Fatalf("expected ErrForbidden on Cancel by non-owner, got %v", err)
		}

		// Owner cancels -> status RELEASED and stock restored to 10
		canceled, err := svc.Cancel(context.Background(), owner, held.ID)
		if err != nil {
			t.Fatalf("cancel: %v", err)
		}
		if canceled.Status != StatusReleased {
			t.Fatalf("expected status RELEASED, got %s", canceled.Status)
		}
		rem, _, err := st.GetRemaining(context.Background(), catID)
		if err != nil || rem != 10 {
			t.Fatalf("expected stock restored to 10, got %d (err=%v)", rem, err)
		}

		// Second cancel rejected with ErrInvalidTransition, stock unchanged
		if _, err := svc.Cancel(context.Background(), owner, held.ID); !errors.Is(err, ErrInvalidTransition) {
			t.Fatalf("expected ErrInvalidTransition on double cancel, got %v", err)
		}
		rem2, _, err := st.GetRemaining(context.Background(), catID)
		if err != nil || rem2 != 10 {
			t.Fatalf("expected stock still 10, got %d (err=%v)", rem2, err)
		}
	})
}

func TestConcurrentSameUser50GoroutinesOnlyOneSucceeds(t *testing.T) {
	svc, _, st, _, _, catID, _ := newTestFixture(t, 100)
	sameUser := uuid.New()

	const goroutines = 50
	start := make(chan struct{})
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	var conflict atomic.Int32
	var unexpected atomic.Int32

	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			<-start
			_, err := svc.Reserve(context.Background(), sameUser, catID, 1)
			switch {
			case err == nil:
				succeeded.Add(1)
			case errors.Is(err, ErrReservationInProgress) || errors.Is(err, ErrAlreadyHeld):
				conflict.Add(1)
			default:
				unexpected.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if unexpected.Load() != 0 {
		t.Fatalf("unexpected errors: %d", unexpected.Load())
	}
	if succeeded.Load() != 1 {
		t.Fatalf("expected exactly 1 reservation for same user, got %d", succeeded.Load())
	}
	if conflict.Load() != goroutines-1 {
		t.Fatalf("expected %d conflicts, got %d", goroutines-1, conflict.Load())
	}
	rem, _, err := st.GetRemaining(context.Background(), catID)
	if err != nil || rem != 99 {
		t.Fatalf("expected remaining stock 99, got %d (err=%v)", rem, err)
	}
}
