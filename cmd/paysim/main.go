// Package main runs the payment gateway simulator (W3-03): payment intents, signed webhooks and chaos modes.
// It is a development and test tool, not a payment system.
//
// `paysim -healthcheck` probes a running simulator on PAYSIM_PORT and exits 0 when it is healthy; the
// container image has no shell, so Docker Compose uses this for its health check.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/rizzsv/warticket-flashsale/internal/paysim"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

const healthcheckTimeout = 2 * time.Second

func main() {
	healthcheck := flag.Bool("healthcheck", false, "probe the running simulator and exit")
	flag.Parse()

	var err error
	if *healthcheck {
		err = probe()
	} else {
		err = run()
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "paysim: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := paysim.LoadConfig()
	if err != nil {
		return err
	}
	log := logger.New("warticket-paysim", "dev", cfg.LogLevel, cfg.LogFormat)

	signer, err := webhooksig.NewSigner(cfg.WebhookSecret, 0)
	if err != nil {
		return err
	}
	dispatcher, err := paysim.NewDispatcher(cfg.DispatcherConfig(), signer, log)
	if err != nil {
		return err
	}
	srv := paysim.NewServer(paysim.NewIntentStore(), dispatcher, cfg.Chaos(), nil, log)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	chaos := cfg.Chaos()
	log.Info("paysim starting", slog.Int("port", cfg.Port), slog.Bool("auto_pay", chaos.AutoPay),
		slog.Float64("duplicate_rate", chaos.DuplicateRate), slog.Float64("fail_rate", chaos.FailRate),
		slog.Duration("delay_max", chaos.DelayMax), slog.Int("webhook_max_attempts", cfg.WebhookAttempts))

	httpSrv := httpserver.NewServer(":"+strconv.Itoa(cfg.Port), srv.Handler())
	runErr := httpserver.Run(ctx, httpSrv, log, cfg.ShutdownTimeout)

	shutdownCtx, cancel := context.WithTimeout(context.Background(), cfg.ShutdownTimeout)
	defer cancel()
	if err := dispatcher.Shutdown(shutdownCtx); err != nil {
		log.Warn("paysim shutdown", slog.String("error", err.Error()))
	}
	return runErr
}

func probe() error {
	port := os.Getenv("PAYSIM_PORT")
	if port == "" {
		port = "8090"
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return fmt.Errorf("invalid PAYSIM_PORT %q", port)
	}
	ctx, cancel := context.WithTimeout(context.Background(), healthcheckTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://127.0.0.1:"+port+"/healthz", nil)
	if err != nil {
		return err
	}
	resp, err := (&http.Client{Timeout: healthcheckTimeout}).Do(req)
	if err != nil {
		return err
	}
	if err := resp.Body.Close(); err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return errors.New("unhealthy: " + resp.Status)
	}
	return nil
}
