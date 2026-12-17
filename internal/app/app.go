// Package app wires the HTTP API and the background worker from their parts. cmd/api, cmd/worker and the
// end-to-end tests all run this wiring, so the tests exercise exactly what is deployed.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/dashboard"
	"github.com/rizzsv/warticket-flashsale/internal/dlq"
	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpserver"
	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/platform/redis"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
	"github.com/rizzsv/warticket-flashsale/internal/ratelimit"
	"github.com/rizzsv/warticket-flashsale/internal/reconcile"
	"github.com/rizzsv/warticket-flashsale/internal/report"
	"github.com/rizzsv/warticket-flashsale/internal/reservation"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
	"github.com/rizzsv/warticket-flashsale/internal/ticket"
	"github.com/rizzsv/warticket-flashsale/internal/waitingroom"
)

// Deps are the connections and settings shared by the API and the worker.
type Deps struct {
	Config config.Config
	Pool   *pgxpool.Pool
	Redis  *goredis.Client
	// MQ is the RabbitMQ client. The caller runs MQ.Run for the lifetime of the process; it connects in the
	// background, so the API serves (checkout never needs the broker) while RabbitMQ is down.
	MQ  *mq.Client
	Log *slog.Logger
}

// WaitingRoomConfig is the waiting room part of cfg.
func WaitingRoomConfig(cfg config.Config) waitingroom.Config {
	return waitingroom.Config{
		DefaultAdmitRate: cfg.QueueAdmitRate, AdmissionTTL: cfg.QueueAdmissionTTL, Interval: cfg.QueueAdmitInterval,
	}
}

// Rate limit rules (W5-02). The reservation bucket belongs to the logged-in user; joining a waiting room and
// reading the catalog are limited per client IP, as RIZ-35 specifies.
const (
	RuleReservation = "reservation"
	RuleQueueJoin   = "queue_join"
	RuleCatalog     = "catalog"
)

// RateLimitRules returns every rate limit rule, configured in one place from cfg.
func RateLimitRules(cfg config.Config) map[string]ratelimit.Rule {
	return map[string]ratelimit.Rule{
		RuleReservation: {Name: RuleReservation, Limit: cfg.RateLimitReservation.Limit, Window: cfg.RateLimitReservation.Window},
		RuleQueueJoin: {Name: RuleQueueJoin, Limit: cfg.RateLimitQueueJoin.Limit, Window: cfg.RateLimitQueueJoin.Window,
			ByIP: true},
		RuleCatalog: {Name: RuleCatalog, Limit: cfg.RateLimitCatalog.Limit, Window: cfg.RateLimitCatalog.Window, ByIP: true},
	}
}

// NewMQClient returns the RabbitMQ client for cfg, declaring the application topology on every connect.
func NewMQClient(cfg config.Config, log *slog.Logger) (*mq.Client, error) {
	return mq.New(mq.Config{
		URL: cfg.AMQPURL, Exchange: messaging.ExchangeOrders, Retry: messaging.RetryPolicy(cfg.MQRetryDelays),
	}, messaging.Topology(cfg.MQRetryDelays), log)
}

// NewAPI builds the HTTP API router. Before returning it restores missing Redis stock keys from PostgreSQL and
// reports differences (W3-05 step 5), so the API never serves reservations from an empty Redis.
func NewAPI(ctx context.Context, d Deps, webhookSigner *webhooksig.Signer) (http.Handler, error) {
	if webhookSigner == nil {
		return nil, errors.New("api needs a webhook signer")
	}
	cfg, log := d.Config, d.Log

	readiness := func(checkCtx context.Context) error {
		probeCtx, cancel := context.WithTimeout(checkCtx, cfg.ReadinessTimeout)
		defer cancel()

		return errors.Join(
			postgres.Ping(probeCtx, d.Pool),
			redis.Ping(probeCtx, d.Redis),
		)
	}

	tokenMgr, err := auth.NewTokenManager(cfg.JWTSecret, cfg.JWTIssuer, cfg.JWTTTL)
	if err != nil {
		return nil, err
	}
	authSvc, err := auth.NewService(auth.NewPostgresUserRepository(d.Pool), tokenMgr)
	if err != nil {
		return nil, err
	}
	authHandler := auth.NewHandler(authSvc, log)

	catalogRepo := catalog.NewPostgresRepository(d.Pool)
	stockStore := stock.NewRedisStore(d.Redis)

	// Startup warm-up: missing keys are restored to quota − sold − HELD − PENDING_PAYMENT, not quota − sold
	// (conflict C8), and differences are reported. Nothing is corrected automatically.
	resvLocker := reservation.NewRedisLocker(d.Redis)
	reconciler := reconcile.NewService(reconcile.NewPostgresRepository(d.Pool), d.Pool, stockStore, resvLocker, log)
	if _, err := reconciler.ReconcileAll(ctx, reconcile.ModeReport, reconcile.SourceStartup); err != nil {
		return nil, fmt.Errorf("warmup redis stock: %w", err)
	}

	catalogSvc := catalog.NewService(catalogRepo, d.Pool, catalog.NewRedisEventCache(d.Redis), stockStore, log)
	catalogHandler := catalog.NewHandler(catalogSvc, log)

	// W5-01: reservations need a waiting room admission for the category's event.
	queueSigner, err := waitingroom.NewTokenSigner(cfg.JWTSecret, cfg.JWTIssuer)
	if err != nil {
		return nil, err
	}
	queueStore := waitingroom.NewStore(d.Redis)
	queueSvc := waitingroom.NewService(queueStore, queueSigner, catalogSvc, WaitingRoomConfig(cfg), log)
	queueHandler := waitingroom.NewHandler(queueSvc, log)
	var depths dashboard.DepthReader // a nil *mq.Client must stay a nil interface
	if d.MQ != nil {
		depths = d.MQ
	}
	dashboardHandler := dashboard.NewHandler(dashboard.NewService(d.Pool, stockStore, queueSvc, depths, d.Redis, log), log)

	resvSvc := reservation.NewService(reservation.NewPostgresRepository(d.Pool), catalogRepo, stockStore, resvLocker,
		cfg.ReservationTTL, log, reservation.WithExpectedStock(reconciler.ExpectedAvailable),
		reservation.WithAdmissionCheck(waitingroom.EventGate))
	resvHandler := reservation.NewHandler(resvSvc, log)

	idemStore, err := idempotency.NewPostgresStore(d.Pool, cfg.IdempotencyTTL, cfg.IdempotencyLockTimeout)
	if err != nil {
		return nil, err
	}
	idem := idempotency.New(idemStore, func(r *http.Request) (uuid.UUID, bool) {
		identity, ok := auth.UserFromContext(r.Context())
		return identity.UserID, ok
	}, log)

	paymentClient, err := payment.NewHTTPClient(cfg.PaymentBaseURL, cfg.PaymentTimeout)
	if err != nil {
		return nil, err
	}
	checkoutSvc := order.NewCheckoutService(order.NewPostgresRepository(d.Pool), d.Pool, paymentClient, order.CheckoutConfig{
		PaymentTTL:  cfg.OrderPaymentTTL,
		CallbackURL: cfg.PaymentCallbackURL,
	}, log)
	orderHandler := order.NewHandler(checkoutSvc, log)

	webhookSvc := order.NewPaymentWebhookService(order.NewPaymentRepository(d.Pool), d.Pool, stockStore, log)
	webhookHandler := order.NewWebhookHandler(webhookSvc, webhookSigner, log)

	requireAuth := auth.RequireAuth(tokenMgr, log)
	limiter := ratelimit.NewLimiter(d.Redis)
	limits := map[string]func(http.Handler) http.Handler{}
	for name, rule := range RateLimitRules(cfg) {
		mw, err := ratelimit.Middleware(limiter, rule, log)
		if err != nil {
			return nil, err
		}
		limits[name] = mw
	}
	return httpserver.NewRouter(cfg, log, readiness, func(r chi.Router) {
		authHandler.RegisterRoutes(r)
		catalogHandler.RegisterRoutes(r, []func(http.Handler) http.Handler{limits[RuleCatalog]}, requireAuth,
			auth.RequireRole(auth.RoleAdmin, log))
		reconcile.NewHandler(reconciler, log).RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log))
		queueHandler.RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log), limits[RuleQueueJoin])
		// The user's reservation bucket is checked before the admission token is claimed.
		resvHandler.RegisterRoutes(r, requireAuth, limits[RuleReservation],
			waitingroom.RequireAdmission(queueSigner, queueStore, log))
		orderHandler.RegisterRoutes(r, requireAuth, idem.Handler)
		ticket.NewHandler(ticket.NewReader(d.Pool), log).RegisterRoutes(r, requireAuth)
		report.NewHandler(report.NewStore(d.Pool), log).RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log))
		var broker dlq.Broker // W4-06: a nil *mq.Client must stay a nil interface
		if d.MQ != nil {
			broker = d.MQ
		}
		dlq.NewHandler(broker, log).RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log))
		dashboardHandler.RegisterRoutes(r, requireAuth, auth.RequireRole(auth.RoleAdmin, log))
		webhookHandler.RegisterRoutes(r)
	}), nil
}

// RunWorker runs the waiting room admission job, the expired reservation sweeper, the expired order sweeper, idempotency key cleanup, Redis
// stock reconciliation and, when d.MQ is set, the outbox relay and the RabbitMQ consumers, until ctx ends or the
// reservation sweeper fails; it then stops the others and waits.
func RunWorker(ctx context.Context, d Deps) error {
	cfg, log := d.Config, d.Log

	catalogRepo := catalog.NewPostgresRepository(d.Pool)
	resvRepo := reservation.NewPostgresRepository(d.Pool)
	stockStore := stock.NewRedisStore(d.Redis)
	resvLocker := reservation.NewRedisLocker(d.Redis)

	sweeper := reservation.NewSweeper(resvRepo, d.Pool, catalogRepo, stockStore, resvLocker, cfg.SweeperInterval,
		cfg.SweeperBatchSize, log)

	idemStore, err := idempotency.NewPostgresStore(d.Pool, cfg.IdempotencyTTL, cfg.IdempotencyLockTimeout)
	if err != nil {
		return err
	}

	orderSweeper := order.NewExpirySweeper(order.NewPostgresRepository(d.Pool), d.Pool, stockStore,
		cfg.SweeperInterval, cfg.SweeperBatchSize, log)

	// W3-05 step 5: at startup and every RECONCILE_INTERVAL (default 1m), report mode only.
	reconciler := reconcile.NewService(reconcile.NewPostgresRepository(d.Pool), d.Pool, stockStore, resvLocker, log)

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	if d.MQ != nil {
		// W4-04: order.paid consumers. Ticket emails go to SMTP (Mailpit in development).
		mailer, err := ticket.NewSMTPMailer(ticket.SMTPConfig{
			Host: cfg.SMTPHost, Port: cfg.SMTPPort, From: cfg.SMTPFrom, TLSPolicy: cfg.SMTPTLSPolicy, Timeout: cfg.SMTPTimeout,
		})
		if err != nil {
			return err
		}
		issuer := ticket.NewIssuer(d.Pool, mailer, ticket.IssuerConfig{
			EmailLease: cfg.TicketEmailLease, SendTimeout: cfg.SMTPTimeout + 5*time.Second,
		}, log)
		confirmer := ticket.NewConfirmer(d.Pool, log)
		reporter := report.NewReporter(d.Pool, log) // W4-05: sales read model
		wg.Add(3)
		go func() {
			defer wg.Done()
			d.MQ.Consume(ctx, messaging.QueueOrderPaidTicket, issuer.Handle)
		}()
		go func() {
			defer wg.Done()
			d.MQ.Consume(ctx, messaging.QueueOrderPaidConfirm, confirmer.Handle)
		}()
		go func() {
			defer wg.Done()
			d.MQ.Consume(ctx, messaging.QueueOrderPaidReport, reporter.Handle)
		}()

		// W4-03: publish committed outbox rows to RabbitMQ.
		relay := outbox.NewRelay(d.Pool, d.MQ, outbox.RelayConfig{
			PollInterval: cfg.OutboxPollInterval, BatchSize: cfg.OutboxBatchSize, PublishTimeout: cfg.OutboxPublishTimeout,
			Retention: cfg.OutboxRetention, CleanupInterval: cfg.OutboxCleanupInterval,
		}, log)
		wg.Add(2)
		go func() {
			defer wg.Done()
			relay.Run(ctx)
		}()
		go func() {
			defer wg.Done()
			d.MQ.Consume(ctx, messaging.QueueDiagnosticsPing, func(_ context.Context, m mq.Delivery) error {
				log.Info("diagnostics ping consumed", slog.String("message_id", m.MessageID))
				return nil
			})
		}()
	}
	// W5-01: waiting room admissions. Safe to run in several workers: the rate is enforced in Redis.
	admitter := waitingroom.NewAdmitter(waitingroom.NewStore(d.Redis), catalogRepo, stockStore, WaitingRoomConfig(cfg), log)
	wg.Add(4)
	go func() {
		defer wg.Done()
		admitter.Run(ctx)
	}()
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
	cancel()
	wg.Wait()
	if runErr != nil {
		log.Error("worker exited with error", slog.String("error", runErr.Error()))
	}
	return runErr
}
