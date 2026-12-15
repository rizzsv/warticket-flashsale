//go:build integration

package stock

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var testRedisEnv *testutil.RedisEnv

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	env, err := testutil.StartRedis(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start redis testcontainer: %v\n", err)
		os.Exit(1)
	}
	testRedisEnv = env

	code := m.Run()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if closeErr := testRedisEnv.Close(closeCtx); closeErr != nil {
		fmt.Fprintf(os.Stderr, "close redis testcontainer: %v\n", closeErr)
	}
	closeCancel()
	os.Exit(code)
}

func TestIntegrationAtomicReserve1000GoroutinesVs100Stock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if err := testRedisEnv.Flush(ctx); err != nil {
		t.Fatalf("flush redis: %v", err)
	}
	client := testRedisEnv.Client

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
