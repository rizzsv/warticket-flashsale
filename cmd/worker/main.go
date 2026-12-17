// Package main provides the background worker entrypoint: expired reservation sweeping, expired
// PENDING_PAYMENT order sweeping, idempotency key cleanup, and Redis stock reconciliation.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/rizzsv/warticket-flashsale/internal/app"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/platform/redis"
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

	mqClient, err := app.NewMQClient(cfg, log)
	if err != nil {
		return err
	}
	mqDone := make(chan struct{})
	go func() {
		defer close(mqDone)
		mqClient.Run(ctx) // connects, declares the topology, and reconnects until shutdown
	}()
	defer func() {
		stop()
		<-mqDone
	}()
	go httpserver.RunPprof(ctx, cfg.PprofAddr, log) // off unless PPROF_ADDR is set (loopback only)

	if err := app.RunWorker(ctx, app.Deps{Config: cfg, Pool: pgPool, Redis: redisClient, MQ: mqClient, Log: log}); err != nil {
		return err
	}

	log.Info("worker shutdown complete")
	return nil
}
