// Package main provides the HTTP API entrypoint.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/platform/redis"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "startup error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	log := logger.New("warticket-api", cfg.AppEnv, cfg.LogLevel, cfg.EffectiveLogFormat())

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

	readiness := func(checkCtx context.Context) error {
		probeCtx, cancel := context.WithTimeout(checkCtx, cfg.ReadinessTimeout)
		defer cancel()

		return errors.Join(
			postgres.Ping(probeCtx, pgPool),
			redis.Ping(probeCtx, redisClient),
		)
	}

	router := httpserver.NewRouter(cfg, log, readiness)
	srv := httpserver.NewServer(cfg.HTTPAddr(), router)

	if err := httpserver.Run(ctx, srv, log, cfg.ShutdownTimeout); err != nil {
		log.Error("http server exited with error", slog.String("error", err.Error()))
		return err
	}

	return nil
}
