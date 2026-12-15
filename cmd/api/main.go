// Package main provides the HTTP API entrypoint.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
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
	router := httpserver.NewRouter(cfg, log, nil)
	srv := httpserver.NewServer(cfg.HTTPAddr(), router)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := httpserver.Run(ctx, srv, log, cfg.ShutdownTimeout); err != nil {
		log.Error("http server exited with error", slog.String("error", err.Error()))
		return err
	}

	return nil
}
