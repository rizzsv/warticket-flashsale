//go:build integration

package stock

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	platformredis "github.com/rizzsv/warticket-flashsale/internal/platform/redis"
)

func TestIntegrationAtomicReserve1000GoroutinesVs100Stock(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Fatal("REDIS_URL must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	client, err := platformredis.New(ctx, redisURL, 2*time.Second)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("close redis: %v", closeErr)
		}
	}()

	store := NewRedisStore(client)
	catID := uuid.New()
	t.Cleanup(func() {
		if delErr := client.Del(context.Background(), Key(catID)).Err(); delErr != nil {
			t.Logf("cleanup stock key: %v", delErr)
		}
	})

	const (
		initialStock = int32(100)
		goroutines   = 1000
	)

	// WarmUp sets stock using SET NX; second WarmUp must NOT overwrite.
	created, err := store.WarmUp(ctx, catID, initialStock)
	if err != nil || !created {
		t.Fatalf("initial WarmUp failed: created=%v err=%v", created, err)
	}
	createdAgain, err := store.WarmUp(ctx, catID, 999)
	if err != nil || createdAgain {
		t.Fatalf("second WarmUp should be no-op: created=%v err=%v", createdAgain, err)
	}

	// Barrier so all 1,000 goroutines hammer Redis concurrently.
	start := make(chan struct{})
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	var soldOut atomic.Int32
	var unexpectedErrs atomic.Int32

	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			<-start
			_, resErr := store.Reserve(ctx, catID, 1)
			switch {
			case resErr == nil:
				succeeded.Add(1)
			case errors.Is(resErr, ErrSoldOut):
				soldOut.Add(1)
			default:
				unexpectedErrs.Add(1)
			}
		}()
	}

	close(start)
	wg.Wait()

	if unexpectedErrs.Load() != 0 {
		t.Fatalf("unexpected errors during concurrent reserve: %d", unexpectedErrs.Load())
	}
	if succeeded.Load() != initialStock {
		t.Fatalf("expected exactly %d successes, got %d", initialStock, succeeded.Load())
	}
	if soldOut.Load() != goroutines-initialStock {
		t.Fatalf("expected exactly %d ErrSoldOut, got %d", goroutines-initialStock, soldOut.Load())
	}

	rem, ok, err := store.GetRemaining(ctx, catID)
	if err != nil || !ok || rem != 0 {
		t.Fatalf("expected final stock 0, got rem=%d ok=%v err=%v", rem, ok, err)
	}

	// Release must never exceed quota.
	remAfterRelease, err := store.Release(ctx, catID, 150, initialStock)
	if err != nil {
		t.Fatalf("release: %v", err)
	}
	if remAfterRelease != initialStock {
		t.Fatalf("expected release capped at quota %d, got %d", initialStock, remAfterRelease)
	}

	// Reserve 10, then call ReleaseOnce concurrently 20 times for the same reservation ID -> only 1 release applies.
	if _, err := store.Reserve(ctx, catID, 10); err != nil {
		t.Fatalf("reserve 10: %v", err)
	}
	resvID := uuid.New()
	t.Cleanup(func() {
		if delErr := client.Del(context.Background(), ReleaseMarkerKey(resvID)).Err(); delErr != nil {
			t.Logf("cleanup marker key: %v", delErr)
		}
	})

	startRel := make(chan struct{})
	var relWG sync.WaitGroup
	var releasedCount atomic.Int32
	relWG.Add(20)
	for range 20 {
		go func() {
			defer relWG.Done()
			<-startRel
			_, didRelease, relErr := store.ReleaseOnce(ctx, catID, resvID, 5, initialStock)
			if relErr != nil {
				unexpectedErrs.Add(1)
				return
			}
			if didRelease {
				releasedCount.Add(1)
			}
		}()
	}
	close(startRel)
	relWG.Wait()

	if unexpectedErrs.Load() != 0 {
		t.Fatalf("unexpected errors during ReleaseOnce: %d", unexpectedErrs.Load())
	}
	if releasedCount.Load() != 1 {
		t.Fatalf("expected ReleaseOnce to execute exactly once, got %d", releasedCount.Load())
	}
	finalRem, _, err := store.GetRemaining(ctx, catID)
	if err != nil || finalRem != 95 {
		t.Fatalf("expected stock 95 (100 - 10 + 5), got %d (err=%v)", finalRem, err)
	}
}
