package idempotency

import (
	"context"
	"log/slog"
	"time"
)

// Expirer deletes keys older than the TTL.
type Expirer interface {
	DeleteExpired(ctx context.Context) (int64, error)
}

// RunCleanup deletes expired keys every interval until ctx is canceled. Expired keys are also reclaimed
// lazily on access, so this only bounds table growth.
func RunCleanup(ctx context.Context, exp Expirer, interval time.Duration, log *slog.Logger) {
	if log == nil {
		log = slog.Default()
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := exp.DeleteExpired(ctx)
			if err != nil {
				if ctx.Err() == nil {
					log.Error("idempotency cleanup failed", slog.String("error", err.Error()))
				}
				continue
			}
			if n > 0 {
				log.Info("idempotency keys expired", slog.Int64("deleted", n))
			}
		}
	}
}
