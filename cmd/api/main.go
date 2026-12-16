// Package main provides the HTTP API entrypoint.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/platform/redis"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
	"github.com/rizzsv/warticket-flashsale/internal/reconcile"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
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

	readiness := func(checkCtx context.Context) error {
		probeCtx, cancel := context.WithTimeout(checkCtx, cfg.ReadinessTimeout)
		defer cancel()

		return errors.Join(
			postgres.Ping(probeCtx, pgPool),
			redis.Ping(probeCtx, redisClient),
		)
	}

	tokenMgr, err := auth.NewTokenManager(cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTTTL)
	if err != nil {
		return err
	}
	userRepo := auth.NewPostgresUserRepository(pgPool)
	authSvc, err := auth.NewService(userRepo, tokenMgr)
	if err != nil {
		return err
	}
	authHandler := auth.NewHandler(authSvc, log)

	catalogRepo := catalog.NewPostgresRepository(pgPool)
	stockStore := stock.NewRedisStore(redisClient)

	// Startup warm-up (W3-05 step 5): missing keys are restored to quota − sold − HELD − PENDING_PAYMENT, not
	// quota − sold (conflict C8), and differences are reported. Nothing is corrected automatically.
	resvLocker := reservation.NewRedisLocker(redisClient)
	reconciler := reconcile.NewService(reconcile.NewPostgresRepository(pgPool), pgPool, stockStore, resvLocker, log)
	if _, err := reconciler.ReconcileAll(ctx, reconcile.ModeReport, reconcile.SourceStartup); err != nil {
		return fmt.Errorf("warmup redis stock: %w", err)
	}

	catalogCache := catalog.NewRedisEventCache(redisClient)
	catalogSvc := catalog.NewService(catalogRepo, pgPool, catalogCache, stockStore, log)
	catalogHandler := catalog.NewHandler(catalogSvc, log)

	resvRepo := reservation.NewPostgresRepository(pgPool)
	resvSvc := reservation.NewService(resvRepo, catalogRepo, stockStore, resvLocker, cfg.ReservationTTL, log,
		reservation.WithExpectedStock(reconciler.ExpectedAvailable))
	resvHandler := reservation.NewHandler(resvSvc, log)

	idemStore, err := idempotency.NewPostgresStore(pgPool, cfg.IdempotencyTTL, cfg.IdempotencyLockTimeout)
	if err != nil {
		return err
	}
	idem := idempotency.New(idemStore, func(r *http.Request) (uuid.UUID, bool) {
		identity, ok := auth.UserFromContext(r.Context())
		return identity.UserID, ok
	}, log)

	paymentClient, err := payment.NewHTTPClient(cfg.PaymentBaseURL, cfg.PaymentTimeout)
	if err != nil {
		return err
	}
	orderRepo := order.NewPostgresRepository(pgPool)
	checkoutSvc := order.NewCheckoutService(orderRepo, pgPool, paymentClient, order.CheckoutConfig{
		PaymentTTL:  cfg.OrderPaymentTTL,
		CallbackURL: cfg.PaymentCallbackURL,
	}, log)
	orderHandler := order.NewHandler(checkoutSvc, log)

	webhookSvc := order.NewPaymentWebhookService(order.NewPaymentRepository(pgPool), pgPool, stockStore, log)
	webhookHandler := order.NewWebhookHandler(webhookSvc, webhookSigner, log)

	requireAuth := auth.RequireAuth(tokenMgr, log)
	router := httpserver.NewRouter(cfg, log, readiness, func(r chi.Router) {
		authHandler.RegisterRoutes(r)
		catalogHandler.RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log))
		reconcile.NewHandler(reconciler, log).RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log))
		resvHandler.RegisterRoutes(r, requireAuth)
		orderHandler.RegisterRoutes(r, requireAuth, idem.Handler)
		webhookHandler.RegisterRoutes(r)
	})
	srv := httpserver.NewServer(cfg.HTTPAddr(), router)

	if err := httpserver.Run(ctx, srv, log, cfg.ShutdownTimeout); err != nil {
		log.Error("http server exited with error", slog.String("error", err.Error()))
		return err
	}

	return nil
}
