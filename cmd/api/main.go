// Package main provides the HTTP API entrypoint.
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
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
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
	// Checked before connecting to anything: the API must not serve without a way to verify payment webhooks.
	webhookSigner, err := webhooksig.NewSigner(cfg.PaymentWebhookSecret, webhooksig.DefaultTolerance)
	if err != nil {
		return fmt.Errorf("PAYMENT_WEBHOOK_SECRET: %w", err)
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

	router, err := app.NewAPI(ctx, app.Deps{Config: cfg, Pool: pgPool, Redis: redisClient, MQ: mqClient, Log: log}, webhookSigner)
	if err != nil {
		return err
	}
	srv := httpserver.NewServer(cfg.HTTPAddr(), router)
	go httpserver.RunPprof(ctx, cfg.PprofAddr, log) // off unless PPROF_ADDR is set (loopback only)

	if err := httpserver.Run(ctx, srv, log, cfg.ShutdownTimeout); err != nil {
		log.Error("http server exited with error", slog.String("error", err.Error()))
		return err
	}

	return nil
}
