package order

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

const (
	defaultExpirySweepInterval = 5 * time.Second
	defaultExpirySweepBatch    = int32(100)
	expiryReleaseTimeout       = 5 * time.Second
)

// StockReleaser returns held stock to Redis at most once per reservation.
// stock.RedisStore satisfies it; the marker is keyed by reservation ID, so an order that expires and a
// reservation release can never both return the same units.
type StockReleaser interface {
	ReleaseOnce(ctx context.Context, categoryID, reservationID uuid.UUID, qty, quota int32) (int32, bool, error)
}

// ExpirySweepResult summarises one expiry cycle.
type ExpirySweepResult struct {
	ExpiredCount       int
	ReleasedCount      int
	FailedReleaseCount int
}

// ExpirySweeper expires PENDING_PAYMENT orders past pay_before and returns their stock to Redis.
// It extends the W1-08 reservation sweeper to the order stage and runs next to it in cmd/worker.
type ExpirySweeper struct {
	repo      Repository
	txPool    postgres.Beginner
	stock     StockReleaser
	interval  time.Duration
	batchSize int32
	nowFn     func() time.Time
	log       *slog.Logger
	// writeEvent writes order.expired in the sweep transaction (W4-02); outbox.Add in production.
	writeEvent outbox.Writer
}

// NewExpirySweeper constructs an ExpirySweeper.
func NewExpirySweeper(repo Repository, txPool postgres.Beginner, stock StockReleaser, interval time.Duration, batchSize int32, log *slog.Logger) *ExpirySweeper {
	if interval <= 0 {
		interval = defaultExpirySweepInterval
	}
	if batchSize < 1 {
		batchSize = defaultExpirySweepBatch
	}
	if log == nil {
		log = slog.Default()
	}
	return &ExpirySweeper{
		repo:       repo,
		txPool:     txPool,
		stock:      stock,
		interval:   interval,
		batchSize:  batchSize,
		nowFn:      time.Now,
		log:        log,
		writeEvent: outbox.Add,
	}
}

// Run executes SweepOnce on every tick until ctx is canceled.
func (s *ExpirySweeper) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.interval)
	defer ticker.Stop()

	s.log.Info("order expiry sweeper started",
		slog.Duration("interval", s.interval),
		slog.Int("batch_size", int(s.batchSize)),
	)
	for {
		select {
		case <-ctx.Done():
			s.log.Info("order expiry sweeper stopped gracefully")
			return nil
		case <-ticker.C:
			if _, err := s.SweepOnce(ctx); err != nil {
				if ctx.Err() != nil {
					s.log.Info("order expiry sweeper stopped gracefully")
					return nil
				}
				s.log.Error("order expiry sweep failed", slog.String("error", err.Error()))
			}
		}
	}
}

// SweepOnce claims expired PENDING_PAYMENT orders (FOR UPDATE SKIP LOCKED), commits them as EXPIRED,
// then releases each order's stock to Redis idempotently. Releasing only after commit means stock is
// never returned for an order that is still payable; a crash in between leaves stock under-allocated
// (never oversold) until W3-05 reconciliation or a retried release.
func (s *ExpirySweeper) SweepOnce(ctx context.Context) (ExpirySweepResult, error) {
	now := s.nowFn().UTC()
	var expired []ExpiredOrder

	err := postgres.WithTx(ctx, s.txPool, func(tx pgx.Tx) error {
		txRepo := s.repo.WithTx(tx)
		rows, err := txRepo.ListExpiredPendingForUpdate(ctx, now, s.batchSize)
		if err != nil {
			return err
		}
		expired = make([]ExpiredOrder, 0, len(rows))
		for _, row := range rows {
			changed, markErr := txRepo.MarkExpired(ctx, row.ID)
			if markErr != nil {
				return fmt.Errorf("expire order %s: %w", row.ID, markErr)
			}
			if !changed {
				continue
			}
			if err := writeSnapshotEvent(ctx, tx, s.writeEvent, txRepo.LoadOrderSnapshot, row.ID, newOrderExpiredEvent); err != nil {
				return fmt.Errorf("write order.expired for %s: %w", row.ID, err)
			}
			expired = append(expired, row)
		}
		return nil
	})
	if err != nil {
		return ExpirySweepResult{}, err
	}

	result := ExpirySweepResult{ExpiredCount: len(expired)}
	if len(expired) == 0 {
		return result, nil
	}

	// Committed: finish the releases even if shutdown cancels ctx.
	baseCtx := context.WithoutCancel(ctx)
	for _, o := range expired {
		relCtx, cancel := context.WithTimeout(baseCtx, expiryReleaseTimeout)
		_, applied, relErr := s.stock.ReleaseOnce(relCtx, o.CategoryID, o.ReservationID, o.Qty, o.Quota)
		cancel()
		if relErr != nil {
			result.FailedReleaseCount++
			s.log.Error("order expiry: redis stock release failed",
				slog.String("order_id", o.ID.String()),
				slog.String("reservation_id", o.ReservationID.String()),
				slog.String("category_id", o.CategoryID.String()),
				slog.Int("qty", int(o.Qty)),
				slog.String("error", relErr.Error()),
			)
			continue
		}
		if applied {
			result.ReleasedCount++
		}
	}

	s.log.Info("order expiry sweeper expired orders",
		slog.Int("expired_count", result.ExpiredCount),
		slog.Int("released_count", result.ReleasedCount),
		slog.Int("failed_release_count", result.FailedReleaseCount),
	)
	return result, nil
}
