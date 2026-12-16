// Package main provides the background worker entrypoint: expired reservation sweeping, expired
// PENDING_PAYMENT order sweeping, idempotency key cleanup, and Redis stock reconciliation.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/platform/redis"
	"github.com/rizzsv/warticket-flashsale/internal/reconcile"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "worker startup error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	log := logger.New("warticket-worker", cfg.AppEnv, cfg.LogLevel, cfg.EffectiveLogFormat())

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	pgPool, err := postgres.New(ctx, postgres.Config{
		URL:             cfg.DatabaseURL,
		MaxConns:        cfg.DBMaxConns,
		MinConns:        cfg.DBMinConns,
		MaxConnLifetime: cfg.DBMaxConnLifetime,
		PingTimeout:     cfg.DBPingTimeout,
	})
	if err != nil {
		return err
	}
	defer pgPool.Close()

	redisClient, err := redis.New(ctx, cfg.RedisURL, cfg.RedisPingTimeout)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := redisClient.Close(); closeErr != nil {
			log.Warn("close redis client", slog.String("error", closeErr.Error()))
		}
	}()

	catalogRepo := catalog.NewPostgresRepository(pgPool)
	resvRepo := reservation.NewPostgresRepository(pgPool)
	stockStore := stock.NewRedisStore(redisClient)
	resvLocker := reservation.NewRedisLocker(redisClient)

	sweeper := reservation.NewSweeper(
		resvRepo,
		pgPool,
		catalogRepo,
		stockStore,
		resvLocker,
		cfg.SweeperInterval,
		cfg.SweeperBatchSize,
		log,
	)

	idemStore, err := idempotency.NewPostgresStore(pgPool, cfg.IdempotencyTTL, cfg.IdempotencyLockTimeout)
	if err != nil {
		return err
	}

	orderSweeper := order.NewExpirySweeper(
		order.NewPostgresRepository(pgPool),
		pgPool,
		stockStore,
		cfg.SweeperInterval,
		cfg.SweeperBatchSize,
		log,
	)

	// W3-05 step 5: at startup and every RECONCILE_INTERVAL (default 1m), report mode only.
	reconciler := reconcile.NewService(reconcile.NewPostgresRepository(pgPool), pgPool, stockStore, resvLocker, log)

	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		reconciler.Run(ctx, cfg.ReconcileInterval, reconcile.ModeReport)
	}()
	go func() {
		defer wg.Done()
		idempotency.RunCleanup(ctx, idemStore, cfg.IdempotencyCleanupInterval, log)
	}()
	go func() {
		defer wg.Done()
		if err := orderSweeper.Run(ctx); err != nil {
			log.Error("order expiry sweeper exited with error", slog.String("error", err.Error()))
		}
	}()

	runErr := sweeper.Run(ctx)
	stop()
	wg.Wait()
	if runErr != nil {
		log.Error("worker exited with error", slog.String("error", runErr.Error()))
		return runErr
	}

	log.Info("worker shutdown complete")
	return nil
}
