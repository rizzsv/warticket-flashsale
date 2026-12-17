package reservation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

const (
	defaultLockTTL          = 5 * time.Second
	defaultCleanupOpTimeout = 3 * time.Second
)

// CatalogLookup defines the minimal catalog queries needed by the reservation service.
type CatalogLookup interface {
	GetCategoryByID(ctx context.Context, id uuid.UUID) (catalog.TicketCategory, error)
	GetEventByID(ctx context.Context, id uuid.UUID) (catalog.Event, error)
}

// Detail is the API/domain view of a reservation including computed pricing.
type Detail struct {
	ID           uuid.UUID  `json:"id"`
	UserID       uuid.UUID  `json:"user_id"`
	EventID      uuid.UUID  `json:"event_id"`
	CategoryID   uuid.UUID  `json:"category_id"`
	Qty          int32      `json:"qty"`
	UnitPriceIDR int64      `json:"unit_price_idr"`
	TotalIDR     int64      `json:"total_idr"`
	Status       Status     `json:"status"`
	ExpiresAt    time.Time  `json:"expires_at"`
	ReleasedAt   *time.Time `json:"released_at,omitempty"`
	CreatedAt    time.Time  `json:"created_at"`
}

// Service implements ticket reservation holding, retrieval, and cancellation.
type Service struct {
	repo       Repository
	catalog    CatalogLookup
	stockStore stock.Store
	locker     Locker
	holdTTL    time.Duration
	lockTTL    time.Duration
	nowFn      func() time.Time
	log        *slog.Logger
	// expectedStock computes the value a missing Redis stock key must be warmed up to.
	expectedStock ExpectedStockFunc
	// admissionCheck, when set, must accept the reservation's event (waiting room, W5-01).
	admissionCheck AdmissionCheckFunc
}

// AdmissionCheckFunc decides whether the request in ctx was admitted to eventID by the waiting room. It returns
// an error wrapping ErrQueueTokenRejected when it was not.
type AdmissionCheckFunc func(ctx context.Context, eventID uuid.UUID) error

// WithAdmissionCheck makes Reserve require a waiting room admission for the category's event. Production wiring
// always sets it (waitingroom.EventGate); service-level tests leave it out.
func WithAdmissionCheck(f AdmissionCheckFunc) Option {
	return func(s *Service) { s.admissionCheck = f }
}

// ExpectedStockFunc returns the stock a category's Redis key must hold: quota − sold − HELD − PENDING_PAYMENT
// (reconcile.Service.ExpectedAvailable, W3-05).
type ExpectedStockFunc func(ctx context.Context, categoryID uuid.UUID) (int32, error)

// Option configures a Service.
type Option func(*Service)

// WithExpectedStock makes the lazy warm-up use the same expected-stock formula as reconciliation (conflict C8).
// Without it the warm-up falls back to quota − sold, which overstates stock while reservations or unpaid
// orders hold units; production wiring always sets it.
func WithExpectedStock(f ExpectedStockFunc) Option {
	return func(s *Service) { s.expectedStock = f }
}

// NewService constructs a reservation Service.
func NewService(
	repo Repository,
	catalogLookup CatalogLookup,
	stockStore stock.Store,
	locker Locker,
	holdTTL time.Duration,
	log *slog.Logger,
	opts ...Option,
) *Service {
	if holdTTL <= 0 {
		holdTTL = 10 * time.Minute
	}
	if log == nil {
		log = slog.Default()
	}
	svc := &Service{
		repo:       repo,
		catalog:    catalogLookup,
		stockStore: stockStore,
		locker:     locker,
		holdTTL:    holdTTL,
		lockTTL:    defaultLockTTL,
		nowFn:      time.Now,
		log:        log,
	}
	for _, opt := range opts {
		opt(svc)
	}
	return svc
}

// Reserve atomically holds qty tickets of categoryID for userID for holdTTL duration.
func (s *Service) Reserve(ctx context.Context, userID, categoryID uuid.UUID, qty int32) (Detail, error) {
	if qty < 1 || qty > MaxQtyPerUser {
		return Detail{}, ErrInvalidQty
	}

	cat, err := s.catalog.GetCategoryByID(ctx, categoryID)
	if err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			return Detail{}, ErrNotFound
		}
		return Detail{}, fmt.Errorf("lookup category: %w", err)
	}

	ev, err := s.catalog.GetEventByID(ctx, cat.EventID)
	if err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			return Detail{}, ErrNotFound
		}
		return Detail{}, fmt.Errorf("lookup event: %w", err)
	}

	now := s.nowFn().UTC()
	if ev.Status != "PUBLISHED" || now.Before(ev.SaleStartsAt.UTC()) || !now.Before(ev.SaleEndsAt.UTC()) {
		return Detail{}, ErrEventNotOnSale
	}
	if s.admissionCheck != nil {
		if err := s.admissionCheck(ctx, ev.ID); err != nil {
			return Detail{}, err
		}
	}

	lockKey := UserEventLockKey(userID, ev.ID)
	lockToken := uuid.NewString()
	acquired, err := s.locker.Acquire(ctx, lockKey, lockToken, s.lockTTL)
	if err != nil {
		return Detail{}, fmt.Errorf("acquire reservation lock: %w", err)
	}
	if !acquired {
		return Detail{}, ErrReservationInProgress
	}
	defer func(parentCtx context.Context) {
		relCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), defaultCleanupOpTimeout)
		defer cancel()
		if relErr := s.locker.Release(relCtx, lockKey, lockToken); relErr != nil {
			s.log.Warn("release reservation lock failed",
				slog.String("lock_key", lockKey),
				slog.String("error", relErr.Error()),
			)
		}
	}(ctx)

	_, err = s.repo.GetActiveByUserAndEvent(ctx, userID, ev.ID)
	if err == nil {
		return Detail{}, ErrAlreadyHeld
	}
	if !errors.Is(err, ErrNotFound) {
		return Detail{}, fmt.Errorf("check active reservation: %w", err)
	}

	if err := s.reserveStockWithLazyWarmUp(ctx, cat, qty); err != nil {
		return Detail{}, err
	}

	resvID := uuid.New()
	expiresAt := s.nowFn().UTC().Add(s.holdTTL)

	created, err := s.repo.Create(ctx, CreateInput{
		ID:         resvID,
		UserID:     userID,
		EventID:    ev.ID,
		CategoryID: cat.ID,
		Qty:        qty,
		ExpiresAt:  expiresAt,
	})
	if err != nil {
		// Compensating release so Redis stock does not leak when DB persistence fails.
		compCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultCleanupOpTimeout)
		defer cancel()
		if _, compErr := s.stockStore.Release(compCtx, cat.ID, qty, cat.Quota); compErr != nil {
			s.log.Error("CRITICAL: compensating stock release failed after db insert error",
				slog.String("category_id", cat.ID.String()),
				slog.Int("qty", int(qty)),
				slog.String("db_error", err.Error()),
				slog.String("release_error", compErr.Error()),
			)
		}
		return Detail{}, err
	}

	if ttlErr := s.locker.SetReservationTTLKey(ctx, created.ID, s.holdTTL); ttlErr != nil {
		s.log.Warn("set reservation ttl key failed",
			slog.String("reservation_id", created.ID.String()),
			slog.String("error", ttlErr.Error()),
		)
	}

	return toDetail(created, cat.PriceIDR), nil
}

// GetByID fetches a reservation owned by userID.
func (s *Service) GetByID(ctx context.Context, userID, reservationID uuid.UUID) (Detail, error) {
	resv, err := s.repo.GetByID(ctx, reservationID)
	if err != nil {
		return Detail{}, err
	}
	if resv.UserID != userID {
		return Detail{}, ErrForbidden
	}

	cat, err := s.catalog.GetCategoryByID(ctx, resv.CategoryID)
	if err != nil {
		return Detail{}, fmt.Errorf("lookup category for reservation: %w", err)
	}
	return toDetail(resv, cat.PriceIDR), nil
}

// Cancel transitions a HELD reservation owned by userID to RELEASED and idempotently returns stock to Redis.
func (s *Service) Cancel(ctx context.Context, userID, reservationID uuid.UUID) (Detail, error) {
	existing, err := s.repo.GetByID(ctx, reservationID)
	if err != nil {
		return Detail{}, err
	}
	if existing.UserID != userID {
		return Detail{}, ErrForbidden
	}
	if !CanTransition(existing.Status, StatusReleased) {
		return Detail{}, ErrInvalidTransition
	}

	released, err := s.repo.ReleaseByIDAndUser(ctx, reservationID, userID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			return Detail{}, ErrInvalidTransition
		}
		return Detail{}, err
	}

	cat, err := s.catalog.GetCategoryByID(ctx, released.CategoryID)
	if err != nil {
		return Detail{}, fmt.Errorf("lookup category for cancel release: %w", err)
	}

	relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), defaultCleanupOpTimeout)
	defer cancel()
	if _, _, relErr := s.stockStore.ReleaseOnce(relCtx, released.CategoryID, released.ID, released.Qty, cat.Quota); relErr != nil {
		s.log.Error("idempotent redis stock release failed after cancel commit",
			slog.String("reservation_id", released.ID.String()),
			slog.String("category_id", released.CategoryID.String()),
			slog.Int("qty", int(released.Qty)),
			slog.String("error", relErr.Error()),
		)
	}

	if delErr := s.locker.DeleteReservationTTLKey(relCtx, released.ID); delErr != nil {
		s.log.Warn("delete reservation ttl key failed",
			slog.String("reservation_id", released.ID.String()),
			slog.String("error", delErr.Error()),
		)
	}

	return toDetail(released, cat.PriceIDR), nil
}

func (s *Service) reserveStockWithLazyWarmUp(ctx context.Context, cat catalog.TicketCategory, qty int32) error {
	_, err := s.stockStore.Reserve(ctx, cat.ID, qty)
	if errors.Is(err, stock.ErrStockNotInitialized) {
		avail := max(cat.Quota-cat.Sold, 0)
		if s.expectedStock != nil {
			expected, expErr := s.expectedStock(ctx, cat.ID)
			if expErr != nil {
				return fmt.Errorf("lazy warmup expected stock: %w", expErr)
			}
			avail = expected
		}
		if _, warmErr := s.stockStore.WarmUp(ctx, cat.ID, avail); warmErr != nil {
			return fmt.Errorf("lazy warmup stock: %w", warmErr)
		}
		_, err = s.stockStore.Reserve(ctx, cat.ID, qty)
	}
	if err != nil {
		if errors.Is(err, stock.ErrSoldOut) {
			return ErrSoldOut
		}
		return fmt.Errorf("reserve stock: %w", err)
	}
	return nil
}

func toDetail(r Reservation, unitPriceIDR int64) Detail {
	return Detail{
		ID:           r.ID,
		UserID:       r.UserID,
		EventID:      r.EventID,
		CategoryID:   r.CategoryID,
		Qty:          r.Qty,
		UnitPriceIDR: unitPriceIDR,
		TotalIDR:     int64(r.Qty) * unitPriceIDR,
		Status:       r.Status,
		ExpiresAt:    r.ExpiresAt.UTC(),
		ReleasedAt:   r.ReleasedAt,
		CreatedAt:    r.CreatedAt.UTC(),
	}
}
