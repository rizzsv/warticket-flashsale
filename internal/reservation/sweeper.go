package reservation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

const (
	defaultSweeperInterval  = 5 * time.Second
	defaultSweeperBatchSize = int32(100)
	defaultReleaseTimeout   = 5 * time.Second
)

// SweepResult summarizes one execution cycle of the expiration sweeper.
type SweepResult struct {
	ExpiredCount       int
	ReleasedCount      int
	FailedReleaseCount int
}

// Sweeper periodically claims expired HELD reservations in PostgreSQL using FOR UPDATE SKIP LOCKED,
// commits their transition to EXPIRED, and idempotently releases held stock back to Redis.
type Sweeper struct {
	repo       Repository
	txPool     postgres.Beginner
	catalog    CatalogLookup
	stockStore stock.Store
	locker     Locker
	interval   time.Duration
	batchSize  int32
	nowFn      func() time.Time
	log        *slog.Logger
}

// NewSweeper constructs a reservation expiration Sweeper.
func NewSweeper(
	repo Repository,
	txPool postgres.Beginner,
	catalogLookup CatalogLookup,
	stockStore stock.Store,
	locker Locker,
	interval time.Duration,
	batchSize int32,
	log *slog.Logger,
) *Sweeper {
	if interval <= 0 {
		interval = defaultSweeperInterval
	}
	if batchSize < 1 {
		batchSize = defaultSweeperBatchSize
	}
	if log == nil {
		log = slog.Default()
	}
	return &Sweeper{
		repo:       repo,
		txPool:     txPool,
		catalog:    catalogLookup,
		stockStore: stockStore,
		locker:     locker,
		interval:   interval,
		batchSize:  batchSize,
		nowFn:      time.Now,
		log:        log,
	}
}

// Run executes SweepOnce on each tick until ctx is canceled, finishing any in-flight sweep cleanly.
func (s *Sweeper) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	s.log.Info("reservation sweeper started",
		slog.Duration("interval", s.interval),
		slog.Int("batch_size", int(s.batchSize)),
	)

	for {
		select {
		case <-ctx.Done():
			s.log.Info("reservation sweeper stopped gracefully")
			return nil
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil {
				if ctx.Err() != nil {
					s.log.Info("reservation sweeper stopped gracefully")
					return nil
				}
				s.log.Error("reservation sweep cycle failed", slog.String("error", err.Error()))
			}
		}
	}
}

// SweepOnce claims up to batchSize expired HELD reservations in a single transaction, commits their
// EXPIRED state, and then releases Redis stock idempotently for each committed reservation.
func (s *Sweeper) SweepOnce(ctx context.Context) (SweepResult, error) {
	now := s.nowFn().UTC()
	var expired []Reservation

	err := postgres.WithTx(ctx, s.txPool, func(tx pgx.Tx) error {
		txRepo := s.repo.WithTx(tx)
		rows, listErr := txRepo.ListExpiredForUpdate(ctx, now, s.batchSize)
		if listErr != nil {
			return fmt.Errorf("list expired reservations: %w", listErr)
		}
		if len(rows) == 0 {
			return nil
		}

		expired = make([]Reservation, 0, len(rows))
		for _, row := range rows {
			if !CanTransition(row.Status, StatusExpired) {
				continue
			}
			updated, markErr := txRepo.MarkExpired(ctx, row.ID)
			if markErr != nil {
				if errors.Is(markErr, ErrNotFound) {
					continue
				}
				return fmt.Errorf("mark reservation %s expired: %w", row.ID, markErr)
			}
			expired = append(expired, updated)
		}
		return nil
	})
	if err != nil {
		return SweepResult{}, err
	}

	result := SweepResult{ExpiredCount: len(expired)}
	if len(expired) == 0 {
		s.log.Debug("sweeper cycle completed", slog.Int("expired_count", 0))
		return result, nil
	}

	// Once DB transitions are committed, use a non-canceled parent context so shutdown
	// does not drop Redis stock releases for already-expired rows.
	baseReleaseCtx := context.WithoutCancel(ctx)
	quotaCache := make(map[uuid.UUID]int32)

	for _, resv := range expired {
		quota, ok := quotaCache[resv.CategoryID]
		if !ok {
			lookupCtx, cancelLookup := context.WithTimeout(baseReleaseCtx, defaultReleaseTimeout)
			cat, catErr := s.catalog.GetCategoryByID(lookupCtx, resv.CategoryID)
			cancelLookup()
			if catErr != nil {
				result.FailedReleaseCount++
				s.log.Error("sweeper failed to lookup category quota for stock release",
					slog.String("reservation_id", resv.ID.String()),
					slog.String("category_id", resv.CategoryID.String()),
					slog.String("error", catErr.Error()),
				)
				continue
			}
			quota = cat.Quota
			quotaCache[resv.CategoryID] = quota
		}

		relCtx, cancelRel := context.WithTimeout(baseReleaseCtx, defaultReleaseTimeout)
		_, applied, relErr := s.stockStore.ReleaseOnce(relCtx, resv.CategoryID, resv.ID, resv.Qty, quota)
		if relErr != nil {
			cancelRel()
			result.FailedReleaseCount++
			s.log.Error("sweeper failed to release redis stock for expired reservation",
				slog.String("reservation_id", resv.ID.String()),
				slog.String("category_id", resv.CategoryID.String()),
				slog.Int("qty", int(resv.Qty)),
				slog.String("error", relErr.Error()),
			)
			continue
		}
		if applied {
			result.ReleasedCount++
		}

		if s.locker != nil {
			if delErr := s.locker.DeleteReservationTTLKey(relCtx, resv.ID); delErr != nil {
				s.log.Warn("sweeper failed to delete reservation ttl key",
					slog.String("reservation_id", resv.ID.String()),
					slog.String("error", delErr.Error()),
				)
			}
		}
		cancelRel()
	}

	s.log.Info("sweeper expired reservations",
		slog.Int("expired_count", result.ExpiredCount),
		slog.Int("released_count", result.ReleasedCount),
		slog.Int("failed_release_count", result.FailedReleaseCount),
	)

	return result, nil
}
