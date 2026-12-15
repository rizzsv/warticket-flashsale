//go:build integration

package reservation

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	platformredis "github.com/rizzsv/warticket-flashsale/internal/platform/redis"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

func openIntegrationDeps(t *testing.T) (*pgxpool.Pool, *goredis.Client) {
	t.Helper()

	dbURL := os.Getenv("DATABASE_URL")
	redisURL := os.Getenv("REDIS_URL")
	if dbURL == "" || redisURL == "" {
		t.Skip("DATABASE_URL and REDIS_URL are required for sweeper integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := postgres.New(ctx, postgres.Config{
		URL:             dbURL,
		MaxConns:        10,
		MinConns:        1,
		MaxConnLifetime: 5 * time.Minute,
		PingTimeout:     3 * time.Second,
	})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	rdb, err := platformredis.New(ctx, redisURL, 2*time.Second)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	t.Cleanup(func() {
		if closeErr := rdb.Close(); closeErr != nil {
			t.Errorf("close redis: %v", closeErr)
		}
	})

	return pool, rdb
}

func TestIntegrationSweeperTTL5sExpiresAndRestoresStock(t *testing.T) {
	pool, rdb := openIntegrationDeps(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	eventID := uuid.New()
	catID := uuid.New()
	userID := uuid.New()
	const quota = int32(20)

	_, err := pool.Exec(ctx,
		`INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		 VALUES ($1, $2, 'Test Venue', now() + interval '24 hours', now() - interval '1 hour', now() + interval '1 hour', 'PUBLISHED')`,
		eventID, "Sweeper TTL Test "+eventID.String(),
	)
	if err != nil {
		t.Fatalf("insert test event: %v", err)
	}
	t.Cleanup(func() {
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM reservations WHERE event_id = $1`, eventID); delErr != nil {
			t.Logf("cleanup reservations: %v", delErr)
		}
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM events WHERE id = $1`, eventID); delErr != nil {
			t.Logf("cleanup event: %v", delErr)
		}
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM users WHERE id = $1`, userID); delErr != nil {
			t.Logf("cleanup user: %v", delErr)
		}
	})

	_, err = pool.Exec(ctx,
		`INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold)
		 VALUES ($1, $2, 'VIP', 500000, $3, 0)`,
		catID, eventID, quota,
	)
	if err != nil {
		t.Fatalf("insert test category: %v", err)
	}

	_, err = pool.Exec(ctx,
		`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'hash-placeholder', 'user')`,
		userID, fmt.Sprintf("sweeper-ttl-%s@test.local", userID.String()),
	)
	if err != nil {
		t.Fatalf("insert test user: %v", err)
	}

	stockStore := stock.NewRedisStore(rdb)
	if _, warmErr := stockStore.WarmUp(ctx, catID, quota); warmErr != nil {
		t.Fatalf("warmup stock: %v", warmErr)
	}
	t.Cleanup(func() {
		if delErr := rdb.Del(context.Background(), stock.Key(catID)).Err(); delErr != nil {
			t.Logf("cleanup redis stock key: %v", delErr)
		}
	})

	catalogRepo := catalog.NewPostgresRepository(pool)
	resvRepo := NewPostgresRepository(pool)
	locker := NewRedisLocker(rdb)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Use 5-second hold TTL per acceptance criteria.
	svc := NewService(resvRepo, catalogRepo, stockStore, locker, 5*time.Second, log)
	detail, err := svc.Reserve(ctx, userID, catID, 3)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	t.Cleanup(func() {
		if delErr := rdb.Del(context.Background(), stock.ReleaseMarkerKey(detail.ID), HoldTTLKey(detail.ID)).Err(); delErr != nil {
			t.Logf("cleanup redis marker: %v", delErr)
		}
	})

	rem, ok, err := stockStore.GetRemaining(ctx, catID)
	if err != nil || !ok || rem != quota-3 {
		t.Fatalf("expected stock %d right after reserve, got rem=%d ok=%v err=%v", quota-3, rem, ok, err)
	}

	sweeper := NewSweeper(resvRepo, pool, catalogRepo, stockStore, locker, time.Second, 100, log)

	// Sweep immediately before 5s TTL elapses: must NOT expire.
	earlyRes, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("early SweepOnce: %v", err)
	}
	if earlyRes.ExpiredCount != 0 {
		t.Fatalf("expected 0 expired before TTL, got %d", earlyRes.ExpiredCount)
	}

	// Wait until after the 5-second hold window expires.
	waitDur := time.Until(detail.ExpiresAt) + 200*time.Millisecond
	if waitDur > 0 {
		timer := time.NewTimer(waitDur)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			t.Fatal("context expired waiting for reservation TTL")
		}
	}

	res, err := sweeper.SweepOnce(ctx)
	if err != nil {
		t.Fatalf("SweepOnce after TTL: %v", err)
	}
	if res.ExpiredCount < 1 {
		t.Fatalf("expected at least 1 expired reservation, got %+v", res)
	}

	got, err := resvRepo.GetByID(ctx, detail.ID)
	if err != nil {
		t.Fatalf("GetByID after sweep: %v", err)
	}
	if got.Status != StatusExpired || got.ReleasedAt == nil {
		t.Fatalf("expected EXPIRED with non-nil released_at, got status=%s released_at=%v", got.Status, got.ReleasedAt)
	}

	remAfter, ok, err := stockStore.GetRemaining(ctx, catID)
	if err != nil || !ok || remAfter != quota {
		t.Fatalf("expected stock restored to %d, got rem=%d ok=%v err=%v", quota, remAfter, ok, err)
	}
}

func TestIntegrationSweeperTwoParallelInstances200Expired(t *testing.T) {
	pool, rdb := openIntegrationDeps(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const (
		totalExpired = 200
		qtyPerResv   = int32(2)
		quota        = int32(1000)
		initialStock = quota - int32(totalExpired)*qtyPerResv // 600
	)

	eventID := uuid.New()
	catID := uuid.New()

	_, err := pool.Exec(ctx,
		`INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		 VALUES ($1, $2, 'Parallel Arena', now() + interval '24 hours', now() - interval '1 hour', now() + interval '1 hour', 'PUBLISHED')`,
		eventID, "Parallel Sweeper Test "+eventID.String(),
	)
	if err != nil {
		t.Fatalf("insert test event: %v", err)
	}

	_, err = pool.Exec(ctx,
		`INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold)
		 VALUES ($1, $2, 'Festival', 250000, $3, 0)`,
		catID, eventID, quota,
	)
	if err != nil {
		t.Fatalf("insert test category: %v", err)
	}

	userIDs := make([]uuid.UUID, totalExpired)
	resvIDs := make([]uuid.UUID, totalExpired)
	expiredAt := time.Now().UTC().Add(-2 * time.Minute)

	for i := range totalExpired {
		uid := uuid.New()
		rid := uuid.New()
		userIDs[i] = uid
		resvIDs[i] = rid

		if _, err := pool.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'hash-placeholder', 'user')`,
			uid, fmt.Sprintf("parallel-sweeper-%d-%s@test.local", i, uid.String()),
		); err != nil {
			t.Fatalf("insert user %d: %v", i, err)
		}
		if _, err := pool.Exec(ctx,
			`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at)
			 VALUES ($1, $2, $3, $4, $5, 'HELD', $6)`,
			rid, uid, eventID, catID, qtyPerResv, expiredAt,
		); err != nil {
			t.Fatalf("insert expired reservation %d: %v", i, err)
		}
	}
	t.Cleanup(func() {
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM reservations WHERE event_id = $1`, eventID); delErr != nil {
			t.Logf("cleanup reservations: %v", delErr)
		}
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM events WHERE id = $1`, eventID); delErr != nil {
			t.Logf("cleanup event: %v", delErr)
		}
		if _, delErr := pool.Exec(context.Background(), `DELETE FROM users WHERE id = ANY($1)`, userIDs); delErr != nil {
			t.Logf("cleanup users: %v", delErr)
		}
		keys := make([]string, 0, len(resvIDs)+1)
		keys = append(keys, stock.Key(catID))
		for _, rid := range resvIDs {
			keys = append(keys, stock.ReleaseMarkerKey(rid))
		}
		if delErr := rdb.Del(context.Background(), keys...).Err(); delErr != nil {
			t.Logf("cleanup redis keys: %v", delErr)
		}
	})

	stockStore := stock.NewRedisStore(rdb)
	if _, err := stockStore.WarmUp(ctx, catID, initialStock); err != nil {
		t.Fatalf("warmup stock: %v", err)
	}

	catalogRepo := catalog.NewPostgresRepository(pool)
	resvRepo := NewPostgresRepository(pool)
	locker := NewRedisLocker(rdb)
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	sweeperA := NewSweeper(resvRepo, pool, catalogRepo, stockStore, locker, time.Second, 50, log)
	sweeperB := NewSweeper(resvRepo, pool, catalogRepo, stockStore, locker, time.Second, 50, log)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var totalExp atomic.Int64
	var totalRel atomic.Int64
	var totalFailed atomic.Int64
	var sweepErrs atomic.Int64

	runWorker := func(sw *Sweeper) {
		defer wg.Done()
		<-start
		for {
			r, swErr := sw.SweepOnce(ctx)
			if swErr != nil {
				sweepErrs.Add(1)
				return
			}
			totalExp.Add(int64(r.ExpiredCount))
			totalRel.Add(int64(r.ReleasedCount))
			totalFailed.Add(int64(r.FailedReleaseCount))
			if r.ExpiredCount == 0 {
				return
			}
		}
	}

	wg.Add(2)
	go runWorker(sweeperA)
	go runWorker(sweeperB)
	close(start)
	wg.Wait()

	if sweepErrs.Load() != 0 {
		t.Fatalf("unexpected sweep errors: %d", sweepErrs.Load())
	}
	if totalFailed.Load() != 0 {
		t.Fatalf("unexpected failed releases: %d", totalFailed.Load())
	}
	if totalExp.Load() != totalExpired {
		t.Fatalf("expected exactly %d expired total across 2 sweepers, got %d", totalExpired, totalExp.Load())
	}
	if totalRel.Load() != totalExpired {
		t.Fatalf("expected exactly %d released total across 2 sweepers, got %d", totalExpired, totalRel.Load())
	}

	var dbExpiredCount int
	if err := pool.QueryRow(ctx,
		`SELECT count(*) FROM reservations WHERE event_id = $1 AND status = 'EXPIRED' AND released_at IS NOT NULL`,
		eventID,
	).Scan(&dbExpiredCount); err != nil {
		t.Fatalf("count expired rows: %v", err)
	}
	if dbExpiredCount != totalExpired {
		t.Fatalf("expected %d EXPIRED rows in DB, got %d", totalExpired, dbExpiredCount)
	}

	rem, ok, err := stockStore.GetRemaining(ctx, catID)
	if err != nil || !ok {
		t.Fatalf("get remaining stock: ok=%v err=%v", ok, err)
	}
	if rem != quota {
		t.Fatalf("expected final stock %d (no double release), got %d", quota, rem)
	}
}
