//go:build integration

package integration_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var testStack *testutil.Stack

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	stack, err := testutil.StartStack(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start integration testcontainers stack: %v\n", err)
		os.Exit(1)
	}
	testStack = stack

	code := m.Run()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if closeErr := testStack.Close(closeCtx); closeErr != nil {
		fmt.Fprintf(os.Stderr, "close integration testcontainers stack: %v\n", closeErr)
	}
	closeCancel()

	os.Exit(code)
}

func resetStack(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	if err := testStack.Reset(ctx); err != nil {
		t.Fatalf("reset testcontainers stack: %v", err)
	}
	return ctx
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestIntegrationConstraintSoldNeverExceedsQuota(t *testing.T) {
	ctx := resetStack(t)

	catRepo := catalog.NewPostgresRepository(testStack.Postgres.Pool)
	now := time.Now().UTC()
	evID := uuid.New()
	catID := uuid.New()

	if _, err := catRepo.CreateEvent(ctx, catalog.CreateEventInput{
		ID:           evID,
		Name:         "Quota Constraint Concert",
		Venue:        "GBK",
		StartsAt:     now.Add(48 * time.Hour),
		SaleStartsAt: now.Add(-time.Hour),
		SaleEndsAt:   now.Add(24 * time.Hour),
		Status:       "PUBLISHED",
	}); err != nil {
		t.Fatalf("CreateEvent: %v", err)
	}

	if _, err := catRepo.CreateTicketCategory(ctx, catalog.CreateCategoryInput{
		ID:       catID,
		EventID:  evID,
		Name:     "VIP",
		PriceIDR: 500000,
		Quota:    10,
	}); err != nil {
		t.Fatalf("CreateTicketCategory: %v", err)
	}

	// Selling 10 of 10 succeeds.
	updated, err := catRepo.IncrementSold(ctx, catID, 10)
	if err != nil {
		t.Fatalf("IncrementSold 10/10: %v", err)
	}
	if updated.Sold != 10 {
		t.Fatalf("expected sold=10, got %d", updated.Sold)
	}

	// Selling 1 more via repository returns ErrInsufficientQuota.
	if _, err := catRepo.IncrementSold(ctx, catID, 1); !errors.Is(err, catalog.ErrInsufficientQuota) {
		t.Fatalf("expected ErrInsufficientQuota, got %v", err)
	}

	// Direct SQL UPDATE violating CHECK (sold >= 0 AND sold <= quota) is rejected by PostgreSQL (23514).
	_, err = testStack.Postgres.Pool.Exec(ctx, `UPDATE ticket_categories SET sold = 11 WHERE id = $1`, catID)
	if err == nil || !postgres.IsCheckViolation(err) {
		t.Fatalf("expected PostgreSQL CHECK constraint violation (23514), got %v", err)
	}
}

func TestIntegrationWithTxRollbackAndCommit(t *testing.T) {
	ctx := resetStack(t)

	// 1. Error inside WithTx rolls back completely.
	rollbackID := uuid.New()
	wantErr := errors.New("intentional rollback")
	err := postgres.WithTx(ctx, testStack.Postgres.Pool, func(tx pgx.Tx) error {
		_, execErr := tx.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'hash', 'user')`,
			rollbackID, "rollback@test.local",
		)
		if execErr != nil {
			return execErr
		}
		return wantErr
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("expected %v, got %v", wantErr, err)
	}

	var count int
	if err := testStack.Postgres.Pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE id = $1`, rollbackID).Scan(&count); err != nil {
		t.Fatalf("query rolled back user: %v", err)
	}
	if count != 0 {
		t.Fatalf("expected 0 rows after rollback, got %d", count)
	}

	// 2. Success inside WithTx commits cleanly.
	commitID := uuid.New()
	err = postgres.WithTx(ctx, testStack.Postgres.Pool, func(tx pgx.Tx) error {
		_, execErr := tx.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'hash', 'user')`,
			commitID, "commit@test.local",
		)
		return execErr
	})
	if err != nil {
		t.Fatalf("commit tx: %v", err)
	}
	if err := testStack.Postgres.Pool.QueryRow(ctx, `SELECT count(*) FROM users WHERE id = $1`, commitID).Scan(&count); err != nil {
		t.Fatalf("query committed user: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected 1 row after commit, got %d", count)
	}
}

func TestIntegrationRedisLuaReserve1000GoroutinesVs100Stock(t *testing.T) {
	ctx := resetStack(t)

	store := stock.NewRedisStore(testStack.Redis.Client)
	catID := uuid.New()

	const (
		initialStock = int32(100)
		goroutines   = 1000
	)

	created, err := store.WarmUp(ctx, catID, initialStock)
	if err != nil || !created {
		t.Fatalf("WarmUp: created=%v err=%v", created, err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	var succeeded atomic.Int32
	var soldOut atomic.Int32
	var unexpected atomic.Int32

	wg.Add(goroutines)
	for range goroutines {
		go func() {
			defer wg.Done()
			<-start
			_, resErr := store.Reserve(ctx, catID, 1)
			switch {
			case resErr == nil:
				succeeded.Add(1)
			case errors.Is(resErr, stock.ErrSoldOut):
				soldOut.Add(1)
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
}

func TestIntegrationEndToEndReservationFlow(t *testing.T) {
	ctx := resetStack(t)

	log := discardLogger()
	userRepo := auth.NewPostgresUserRepository(testStack.Postgres.Pool)
	tokenMgr, err := auth.NewTokenManager("integration-test-secret-32-chars", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("NewTokenManager: %v", err)
	}
	authSvc, err := auth.NewServiceWithCost(userRepo, tokenMgr, bcrypt.MinCost)
	if err != nil {
		t.Fatalf("auth.NewServiceWithCost: %v", err)
	}

	user1, err := authSvc.Register(ctx, "buyer1@test.local", "StrongPass123!")
	if err != nil {
		t.Fatalf("Register buyer1: %v", err)
	}
	user2, err := authSvc.Register(ctx, "buyer2@test.local", "StrongPass123!")
	if err != nil {
		t.Fatalf("Register buyer2: %v", err)
	}
	loginRes, err := authSvc.Login(ctx, "buyer1@test.local", "StrongPass123!")
	if err != nil {
		t.Fatalf("Login buyer1: %v", err)
	}
	identity, err := tokenMgr.Verify(loginRes.AccessToken)
	if err != nil || identity.UserID != user1.ID {
		t.Fatalf("Verify JWT failed: id=%+v err=%v", identity, err)
	}

	catalogRepo := catalog.NewPostgresRepository(testStack.Postgres.Pool)
	stockStore := stock.NewRedisStore(testStack.Redis.Client)
	catalogCache := catalog.NewRedisEventCache(testStack.Redis.Client)
	catalogSvc := catalog.NewService(catalogRepo, testStack.Postgres.Pool, catalogCache, stockStore, log)

	now := time.Now().UTC()
	createdEv, err := catalogSvc.CreateEvent(ctx, catalog.CreateEventParams{
		Name:         "E2E Flash Sale",
		Venue:        "GBK Main Stadium",
		StartsAt:     now.Add(48 * time.Hour),
		SaleStartsAt: now.Add(-time.Hour),
		SaleEndsAt:   now.Add(24 * time.Hour),
		Status:       "PUBLISHED",
		Categories: []catalog.CreateEventCategoryParams{
			{Name: "CAT 1", PriceIDR: 750000, Quota: 10},
		},
	})
	if err != nil {
		t.Fatalf("CreateEvent: %v", err)
	}
	catID := createdEv.Categories[0].ID

	if _, err := stockStore.WarmUp(ctx, catID, 10); err != nil {
		t.Fatalf("WarmUp: %v", err)
	}

	resvRepo := reservation.NewPostgresRepository(testStack.Postgres.Pool)
	locker := reservation.NewRedisLocker(testStack.Redis.Client)
	resvSvc := reservation.NewService(resvRepo, catalogRepo, stockStore, locker, 10*time.Minute, log)

	// 1. User 1 reserves 3 tickets -> stock drops to 7.
	held, err := resvSvc.Reserve(ctx, user1.ID, catID, 3)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if held.Status != reservation.StatusHeld || held.TotalIDR != 2250000 {
		t.Fatalf("unexpected held reservation: %+v", held)
	}
	rem, ok, err := stockStore.GetRemaining(ctx, catID)
	if err != nil || !ok || rem != 7 {
		t.Fatalf("expected remaining 7, got rem=%d ok=%v err=%v", rem, ok, err)
	}

	// 2. Duplicate active reservation by same user on same event rejected (ErrAlreadyHeld).
	if _, err := resvSvc.Reserve(ctx, user1.ID, catID, 1); !errors.Is(err, reservation.ErrAlreadyHeld) {
		t.Fatalf("expected ErrAlreadyHeld, got %v", err)
	}

	// 3. Non-owner GetByID rejected (ErrForbidden).
	if _, err := resvSvc.GetByID(ctx, user2.ID, held.ID); !errors.Is(err, reservation.ErrForbidden) {
		t.Fatalf("expected ErrForbidden for non-owner, got %v", err)
	}

	// 4. Owner cancels -> status RELEASED and stock restored to 10.
	canceled, err := resvSvc.Cancel(ctx, user1.ID, held.ID)
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if canceled.Status != reservation.StatusReleased || canceled.ReleasedAt == nil {
		t.Fatalf("expected RELEASED with released_at, got %+v", canceled)
	}
	remAfter, ok, err := stockStore.GetRemaining(ctx, catID)
	if err != nil || !ok || remAfter != 10 {
		t.Fatalf("expected restored stock 10, got rem=%d ok=%v err=%v", remAfter, ok, err)
	}
}

func TestIntegrationSweeperTwoParallelInstances200Expired(t *testing.T) {
	ctx := resetStack(t)

	const (
		totalExpired = 200
		qtyPerResv   = int32(2)
		quota        = int32(1000)
		initialStock = quota - int32(totalExpired)*qtyPerResv // 600
	)

	eventID := uuid.New()
	catID := uuid.New()
	if _, err := testStack.Postgres.Pool.Exec(ctx,
		`INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		 VALUES ($1, 'Parallel Sweeper Arena', 'ICE BSD', now() + interval '24 hours', now() - interval '1 hour', now() + interval '1 hour', 'PUBLISHED')`,
		eventID,
	); err != nil {
		t.Fatalf("insert event: %v", err)
	}
	if _, err := testStack.Postgres.Pool.Exec(ctx,
		`INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold)
		 VALUES ($1, $2, 'Festival', 300000, $3, 0)`,
		catID, eventID, quota,
	); err != nil {
		t.Fatalf("insert category: %v", err)
	}

	expiredAt := time.Now().UTC().Add(-5 * time.Minute)
	for i := range totalExpired {
		uid := uuid.New()
		rid := uuid.New()
		if _, err := testStack.Postgres.Pool.Exec(ctx,
			`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'hash', 'user')`,
			uid, fmt.Sprintf("tc-sweeper-%d@test.local", i),
		); err != nil {
			t.Fatalf("insert user %d: %v", i, err)
		}
		if _, err := testStack.Postgres.Pool.Exec(ctx,
			`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at)
			 VALUES ($1, $2, $3, $4, $5, 'HELD', $6)`,
			rid, uid, eventID, catID, qtyPerResv, expiredAt,
		); err != nil {
			t.Fatalf("insert reservation %d: %v", i, err)
		}
	}

	stockStore := stock.NewRedisStore(testStack.Redis.Client)
	if _, err := stockStore.WarmUp(ctx, catID, initialStock); err != nil {
		t.Fatalf("WarmUp: %v", err)
	}

	catalogRepo := catalog.NewPostgresRepository(testStack.Postgres.Pool)
	resvRepo := reservation.NewPostgresRepository(testStack.Postgres.Pool)
	locker := reservation.NewRedisLocker(testStack.Redis.Client)
	log := discardLogger()

	sweeperA := reservation.NewSweeper(resvRepo, testStack.Postgres.Pool, catalogRepo, stockStore, locker, time.Second, 50, log)
	sweeperB := reservation.NewSweeper(resvRepo, testStack.Postgres.Pool, catalogRepo, stockStore, locker, time.Second, 50, log)

	start := make(chan struct{})
	var wg sync.WaitGroup
	var totalExp atomic.Int64
	var totalRel atomic.Int64
	var sweepErrs atomic.Int64

	run := func(sw *reservation.Sweeper) {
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
			if r.ExpiredCount == 0 {
				return
			}
		}
	}

	wg.Add(2)
	go run(sweeperA)
	go run(sweeperB)
	close(start)
	wg.Wait()

	if sweepErrs.Load() != 0 {
		t.Fatalf("unexpected sweep errors: %d", sweepErrs.Load())
	}
	if totalExp.Load() != totalExpired || totalRel.Load() != totalExpired {
		t.Fatalf("expected %d expired & released, got exp=%d rel=%d", totalExpired, totalExp.Load(), totalRel.Load())
	}

	rem, ok, err := stockStore.GetRemaining(ctx, catID)
	if err != nil || !ok || rem != quota {
		t.Fatalf("expected final stock %d (no double release), got rem=%d ok=%v err=%v", quota, rem, ok, err)
	}
}
