// Package config loads and validates application configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"net"
	"net/mail"
	"net/netip"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

var validEnvs = []string{"dev", "staging", "prod"}

var validLogLevels = []string{"debug", "info", "warn", "error"}

var validLogFormats = []string{"", "json", "text"}

// Config holds the 12-factor application configuration loaded from environment variables.
type Config struct {
	AppEnv                     string        `env:"APP_ENV,required,notEmpty"`
	HTTPPort                   int           `env:"HTTP_PORT,required,notEmpty"`
	DatabaseURL                string        `env:"DATABASE_URL,required,notEmpty"`
	RedisURL                   string        `env:"REDIS_URL,required,notEmpty"`
	AMQPURL                    string        `env:"AMQP_URL,required,notEmpty"`
	JWTSecret                  string        `env:"JWT_SECRET,required,notEmpty"`
	JWTTTL                     time.Duration `env:"JWT_TTL" envDefault:"1h"`
	JWTIssuer                  string        `env:"JWT_ISSUER" envDefault:"warticket-api"`
	ReservationTTL             time.Duration `env:"RESERVATION_TTL" envDefault:"10m"`
	SweeperInterval            time.Duration `env:"SWEEPER_INTERVAL" envDefault:"5s"`
	SweeperBatchSize           int32         `env:"SWEEPER_BATCH_SIZE" envDefault:"100"`
	IdempotencyTTL             time.Duration `env:"IDEMPOTENCY_TTL" envDefault:"24h"`
	IdempotencyLockTimeout     time.Duration `env:"IDEMPOTENCY_LOCK_TIMEOUT" envDefault:"60s"`
	IdempotencyCleanupInterval time.Duration `env:"IDEMPOTENCY_CLEANUP_INTERVAL" envDefault:"1h"`
	OrderPaymentTTL            time.Duration `env:"ORDER_PAYMENT_TTL" envDefault:"15m"`
	PaymentBaseURL             string        `env:"PAYMENT_BASE_URL" envDefault:"http://localhost:8090"`
	PaymentCallbackURL         string        `env:"PAYMENT_CALLBACK_URL" envDefault:"http://localhost:8082/v1/webhooks/payment"`
	PaymentTimeout             time.Duration `env:"PAYMENT_TIMEOUT" envDefault:"5s"`
	ShutdownTimeout            time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"15s"`
	LogLevel                   string        `env:"LOG_LEVEL" envDefault:"info"`
	LogFormat                  string        `env:"LOG_FORMAT" envDefault:""`
	DBMaxConns                 int32         `env:"DB_MAX_CONNS" envDefault:"10"`
	DBMinConns                 int32         `env:"DB_MIN_CONNS" envDefault:"2"`
	DBMaxConnLifetime          time.Duration `env:"DB_MAX_CONN_LIFETIME" envDefault:"30m"`
	DBPingTimeout              time.Duration `env:"DB_PING_TIMEOUT" envDefault:"3s"`
	RedisPingTimeout           time.Duration `env:"REDIS_PING_TIMEOUT" envDefault:"2s"`
	ReadinessTimeout           time.Duration `env:"READINESS_TIMEOUT" envDefault:"1s"`

	// PaymentWebhookSecret verifies payment webhooks (W3-04). Only the API needs it, so it is not required here;
	// the API refuses to start when it is shorter than 32 bytes (webhooksig.NewSigner). Never logged.
	PaymentWebhookSecret string `env:"PAYMENT_WEBHOOK_SECRET"`

	// ReconcileInterval is how often the worker reconciles Redis stock with PostgreSQL (W3-05).
	ReconcileInterval time.Duration `env:"RECONCILE_INTERVAL" envDefault:"1m"`

	// Outbox relay in the worker (W4-03): poll interval, rows per transaction, per-message confirm timeout,
	// how long published rows are kept, and how often they are cleaned up.
	OutboxPollInterval    time.Duration `env:"OUTBOX_POLL_INTERVAL" envDefault:"500ms"`
	OutboxBatchSize       int32         `env:"OUTBOX_BATCH_SIZE" envDefault:"100"`
	OutboxPublishTimeout  time.Duration `env:"OUTBOX_PUBLISH_TIMEOUT" envDefault:"5s"`
	OutboxRetention       time.Duration `env:"OUTBOX_RETENTION" envDefault:"168h"`
	OutboxCleanupInterval time.Duration `env:"OUTBOX_CLEANUP_INTERVAL" envDefault:"1h"`

	// SMTP for ticket emails sent by the worker (W4-04). Defaults point at Mailpit from the dev compose file.
	// SMTP_TLS_POLICY is none, opportunistic (STARTTLS when offered) or mandatory.
	SMTPHost         string        `env:"SMTP_HOST" envDefault:"localhost"`
	SMTPPort         int           `env:"SMTP_PORT" envDefault:"1025"`
	SMTPFrom         string        `env:"SMTP_FROM" envDefault:"WarTicket <tiket@warticket.local>"`
	SMTPTLSPolicy    string        `env:"SMTP_TLS_POLICY" envDefault:"opportunistic"`
	SMTPTimeout      time.Duration `env:"SMTP_TIMEOUT" envDefault:"10s"`
	TicketEmailLease time.Duration `env:"TICKET_EMAIL_LEASE" envDefault:"2m"`

	// MQRetryDelays are the waits before each retry of a failed message (W4-06): 1 to 5 increasing delays between
	// 100ms and 1h. A message is handled at most len+1 times, then dead-lettered. Changing them declares new
	// delay queues (their names carry the delay); messages still waiting in the old ones are delivered as usual.
	// Their sum must exceed TICKET_EMAIL_LEASE.
	MQRetryDelays []time.Duration `env:"MQ_RETRY_DELAYS" envSeparator:"," envDefault:"5s,30s,2m"`

	// Waiting room (W5-01). The worker admits QUEUE_ADMIT_RATE users per second per event (admins can override it
	// per event) every QUEUE_ADMIT_INTERVAL; an admission and its token last QUEUE_ADMISSION_TTL. The rate is an
	// operational setting tuned in W5-05, not a business rule.
	QueueAdmitRate     int           `env:"QUEUE_ADMIT_RATE" envDefault:"50"`
	QueueAdmitInterval time.Duration `env:"QUEUE_ADMIT_INTERVAL" envDefault:"1s"`
	QueueAdmissionTTL  time.Duration `env:"QUEUE_ADMISSION_TTL" envDefault:"5m"`

	// Rate limits (W5-02), written "<requests>/<window>": a caller may burst <requests> and then make <requests>
	// per <window>. The defaults are the rules given in RIZ-35: reservations 5/min per user, joining a waiting
	// room 10/min per IP, the catalog 60/min per IP.
	RateLimitReservation RateRule `env:"RATE_LIMIT_RESERVATION" envDefault:"5/1m"`
	RateLimitQueueJoin   RateRule `env:"RATE_LIMIT_QUEUE_JOIN" envDefault:"10/1m"`
	RateLimitCatalog     RateRule `env:"RATE_LIMIT_CATALOG" envDefault:"60/1m"`
	// TrustedProxies are the CIDRs of reverse proxies whose X-Forwarded-For is believed (W5-02). Empty, the client
	// IP is the TCP peer and X-Forwarded-For is ignored.
	TrustedProxies []string `env:"TRUSTED_PROXIES" envSeparator:","`

	// PprofAddr turns on net/http/pprof on its own listener (W5-05), e.g. 127.0.0.1:6060. Empty (default): off.
	// Only a loopback address is accepted: profiles expose internals and must never be public.
	PprofAddr string `env:"PPROF_ADDR"`
}

// RateRule is a rate limit read from the environment as "<requests>/<window>", e.g. "5/1m".
type RateRule struct {
	Limit  int
	Window time.Duration
}

// UnmarshalText parses "<requests>/<window>".
func (r *RateRule) UnmarshalText(text []byte) error {
	limit, window, ok := strings.Cut(strings.TrimSpace(string(text)), "/")
	if !ok {
		return fmt.Errorf("rate limit %q must look like <requests>/<window>, e.g. 5/1m", text)
	}
	n, err := strconv.Atoi(strings.TrimSpace(limit))
	if err != nil {
		return fmt.Errorf("rate limit %q: requests must be a whole number", text)
	}
	d, err := time.ParseDuration(strings.TrimSpace(window))
	if err != nil {
		return fmt.Errorf("rate limit %q: window must be a duration such as 1m", text)
	}
	r.Limit, r.Window = n, d
	return nil
}

// String formats the rule the way it is configured.
func (r RateRule) String() string {
	return fmt.Sprintf("%d/%s", r.Limit, r.Window)
}

const (
	maxRateLimit  = 1_000_000
	minRateWindow = time.Second
	maxRateWindow = 24 * time.Hour
)

func validateRateRule(name string, r RateRule) error {
	if r.Limit < 1 || r.Limit > maxRateLimit || r.Window < minRateWindow || r.Window > maxRateWindow {
		return fmt.Errorf("%s must allow 1 to %d requests per %s to %s, got %s", name, maxRateLimit, minRateWindow,
			maxRateWindow, r)
	}
	return nil
}

const (
	maxRetryDelays = 5
	minRetryDelay  = 100 * time.Millisecond
	maxRetryDelay  = time.Hour
)

// Load parses configuration from the OS environment and validates all values.
func Load() (Config, error) {
	return Parse(nil)
}

// Parse parses configuration from the provided environment map (or OS environment when nil) and validates it.
func Parse(environ map[string]string) (Config, error) {
	var cfg Config
	opts := env.Options{}
	if environ != nil {
		opts.Environment = environ
	}

	if err := env.ParseWithOptions(&cfg, opts); err != nil {
		return Config{}, fmt.Errorf("parse environment config: %w", err)
	}

	cfg.AppEnv = strings.ToLower(strings.TrimSpace(cfg.AppEnv))
	cfg.LogLevel = strings.ToLower(strings.TrimSpace(cfg.LogLevel))
	cfg.LogFormat = strings.ToLower(strings.TrimSpace(cfg.LogFormat))
	proxies := cfg.TrustedProxies[:0]
	for _, p := range cfg.TrustedProxies {
		if p = strings.TrimSpace(p); p != "" {
			proxies = append(proxies, p)
		}
	}
	cfg.TrustedProxies = proxies

	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("validate config: %w", err)
	}

	return cfg, nil
}

func sumDurations(ds []time.Duration) time.Duration {
	var total time.Duration
	for _, d := range ds {
		total += d
	}
	return total
}

func validateRetryDelays(delays []time.Duration) error {
	if len(delays) < 1 || len(delays) > maxRetryDelays {
		return fmt.Errorf("MQ_RETRY_DELAYS must list 1 to %d delays, got %d", maxRetryDelays, len(delays))
	}
	for i, d := range delays {
		if d < minRetryDelay || d > maxRetryDelay {
			return fmt.Errorf("MQ_RETRY_DELAYS must be between %s and %s, got %s", minRetryDelay, maxRetryDelay, d)
		}
		if i > 0 && d <= delays[i-1] {
			return fmt.Errorf("MQ_RETRY_DELAYS must increase, got %s after %s", d, delays[i-1])
		}
	}
	return nil
}

func (c Config) validate() error {
	var errs []error

	if !slices.Contains(validEnvs, c.AppEnv) {
		errs = append(errs, fmt.Errorf("APP_ENV must be one of %v, got %q", validEnvs, c.AppEnv))
	}
	if c.HTTPPort < 1 || c.HTTPPort > 65535 {
		errs = append(errs, fmt.Errorf("HTTP_PORT must be between 1 and 65535, got %d", c.HTTPPort))
	}
	if c.ReservationTTL <= 0 {
		errs = append(errs, fmt.Errorf("RESERVATION_TTL must be positive, got %s", c.ReservationTTL))
	}
	if c.SweeperInterval <= 0 {
		errs = append(errs, fmt.Errorf("SWEEPER_INTERVAL must be positive, got %s", c.SweeperInterval))
	}
	if c.SweeperBatchSize < 1 {
		errs = append(errs, fmt.Errorf("SWEEPER_BATCH_SIZE must be >= 1, got %d", c.SweeperBatchSize))
	}
	if c.IdempotencyTTL <= 0 {
		errs = append(errs, fmt.Errorf("IDEMPOTENCY_TTL must be positive, got %s", c.IdempotencyTTL))
	}
	if c.IdempotencyLockTimeout <= 0 {
		errs = append(errs, fmt.Errorf("IDEMPOTENCY_LOCK_TIMEOUT must be positive, got %s", c.IdempotencyLockTimeout))
	}
	if c.IdempotencyCleanupInterval <= 0 {
		errs = append(errs, fmt.Errorf("IDEMPOTENCY_CLEANUP_INTERVAL must be positive, got %s", c.IdempotencyCleanupInterval))
	}
	if c.ReconcileInterval <= 0 {
		errs = append(errs, fmt.Errorf("RECONCILE_INTERVAL must be positive, got %s", c.ReconcileInterval))
	}
	for name, d := range map[string]time.Duration{
		"OUTBOX_POLL_INTERVAL": c.OutboxPollInterval, "OUTBOX_PUBLISH_TIMEOUT": c.OutboxPublishTimeout,
		"OUTBOX_RETENTION": c.OutboxRetention, "OUTBOX_CLEANUP_INTERVAL": c.OutboxCleanupInterval,
	} {
		if d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be positive, got %s", name, d))
		}
	}
	if strings.TrimSpace(c.SMTPHost) == "" {
		errs = append(errs, errors.New("SMTP_HOST must not be empty"))
	}
	if c.SMTPPort < 1 || c.SMTPPort > 65535 {
		errs = append(errs, fmt.Errorf("SMTP_PORT must be between 1 and 65535, got %d", c.SMTPPort))
	}
	if _, err := mail.ParseAddress(c.SMTPFrom); err != nil {
		errs = append(errs, fmt.Errorf("SMTP_FROM must be an email address, got %q", c.SMTPFrom))
	}
	if p := c.SMTPTLSPolicy; p != "none" && p != "opportunistic" && p != "mandatory" {
		errs = append(errs, fmt.Errorf("SMTP_TLS_POLICY must be none, opportunistic or mandatory, got %q", p))
	}
	if c.SMTPTimeout <= 0 || c.TicketEmailLease <= c.SMTPTimeout {
		errs = append(errs, fmt.Errorf("SMTP_TIMEOUT must be positive and shorter than TICKET_EMAIL_LEASE, got %s and %s",
			c.SMTPTimeout, c.TicketEmailLease))
	}
	if c.QueueAdmitRate < 1 || c.QueueAdmitRate > 100000 {
		errs = append(errs, fmt.Errorf("QUEUE_ADMIT_RATE must be between 1 and 100000, got %d", c.QueueAdmitRate))
	}
	if c.QueueAdmitInterval < 10*time.Millisecond || c.QueueAdmitInterval > time.Minute {
		errs = append(errs, fmt.Errorf("QUEUE_ADMIT_INTERVAL must be between 10ms and 1m, got %s", c.QueueAdmitInterval))
	}
	if c.QueueAdmissionTTL < 10*time.Second || c.QueueAdmissionTTL > time.Hour {
		errs = append(errs, fmt.Errorf("QUEUE_ADMISSION_TTL must be between 10s and 1h, got %s", c.QueueAdmissionTTL))
	}
	for _, r := range []struct {
		name string
		rule RateRule
	}{
		{"RATE_LIMIT_RESERVATION", c.RateLimitReservation},
		{"RATE_LIMIT_QUEUE_JOIN", c.RateLimitQueueJoin},
		{"RATE_LIMIT_CATALOG", c.RateLimitCatalog},
	} {
		if err := validateRateRule(r.name, r.rule); err != nil {
			errs = append(errs, err)
		}
	}
	for _, cidr := range c.TrustedProxies {
		if _, err := netip.ParsePrefix(cidr); err != nil {
			errs = append(errs, fmt.Errorf("TRUSTED_PROXIES must list CIDR prefixes such as 10.0.0.0/8, got %q", cidr))
		}
	}
	if c.PprofAddr != "" && !isLoopbackAddr(c.PprofAddr) {
		errs = append(errs, fmt.Errorf("PPROF_ADDR must be a loopback host:port such as 127.0.0.1:6060 (profiles are never public), got %q", c.PprofAddr))
	}
	if err := validateRetryDelays(c.MQRetryDelays); err != nil {
		errs = append(errs, err)
	} else if total := sumDurations(c.MQRetryDelays); c.TicketEmailLease >= total {
		// A worker that dies while holding the lease leaves the email unsent until the lease expires; the message
		// is retried meanwhile (ticket.ErrEmailInProgress), so the retries must outlast the lease (W4-07).
		errs = append(errs, fmt.Errorf("TICKET_EMAIL_LEASE must be shorter than the sum of MQ_RETRY_DELAYS (%s), got %s",
			total, c.TicketEmailLease))
	}
	if c.OutboxBatchSize < 1 || c.OutboxBatchSize > 1000 {
		errs = append(errs, fmt.Errorf("OUTBOX_BATCH_SIZE must be between 1 and 1000, got %d", c.OutboxBatchSize))
	}
	if c.OrderPaymentTTL <= 0 {
		errs = append(errs, fmt.Errorf("ORDER_PAYMENT_TTL must be positive, got %s", c.OrderPaymentTTL))
	}
	if c.PaymentTimeout <= 0 {
		errs = append(errs, fmt.Errorf("PAYMENT_TIMEOUT must be positive, got %s", c.PaymentTimeout))
	}
	if !isAbsoluteHTTPURL(c.PaymentBaseURL) {
		errs = append(errs, fmt.Errorf("PAYMENT_BASE_URL must be an absolute http(s) URL, got %q", c.PaymentBaseURL))
	}
	if !isAbsoluteHTTPURL(c.PaymentCallbackURL) {
		errs = append(errs, fmt.Errorf("PAYMENT_CALLBACK_URL must be an absolute http(s) URL, got %q", c.PaymentCallbackURL))
	}
	if c.JWTTTL <= 0 {
		errs = append(errs, fmt.Errorf("JWT_TTL must be positive, got %s", c.JWTTTL))
	}
	if c.ShutdownTimeout <= 0 {
		errs = append(errs, fmt.Errorf("SHUTDOWN_TIMEOUT must be positive, got %s", c.ShutdownTimeout))
	}
	if !slices.Contains(validLogLevels, c.LogLevel) {
		errs = append(errs, fmt.Errorf("LOG_LEVEL must be one of %v, got %q", validLogLevels, c.LogLevel))
	}
	if !slices.Contains(validLogFormats, c.LogFormat) {
		errs = append(errs, fmt.Errorf("LOG_FORMAT must be one of [json text] when set, got %q", c.LogFormat))
	}
	if c.DBMaxConns < 1 {
		errs = append(errs, fmt.Errorf("DB_MAX_CONNS must be >= 1, got %d", c.DBMaxConns))
	}
	if c.DBMinConns < 0 || c.DBMinConns > c.DBMaxConns {
		errs = append(errs, fmt.Errorf("DB_MIN_CONNS must be between 0 and DB_MAX_CONNS (%d), got %d", c.DBMaxConns, c.DBMinConns))
	}
	if c.DBMaxConnLifetime <= 0 {
		errs = append(errs, fmt.Errorf("DB_MAX_CONN_LIFETIME must be positive, got %s", c.DBMaxConnLifetime))
	}
	if c.DBPingTimeout <= 0 {
		errs = append(errs, fmt.Errorf("DB_PING_TIMEOUT must be positive, got %s", c.DBPingTimeout))
	}
	if c.RedisPingTimeout <= 0 {
		errs = append(errs, fmt.Errorf("REDIS_PING_TIMEOUT must be positive, got %s", c.RedisPingTimeout))
	}
	if c.ReadinessTimeout <= 0 {
		errs = append(errs, fmt.Errorf("READINESS_TIMEOUT must be positive, got %s", c.ReadinessTimeout))
	}

	return errors.Join(errs...)
}

func isAbsoluteHTTPURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != ""
}

// IsDev reports whether the application is running in the dev environment.
func (c Config) IsDev() bool {
	return c.AppEnv == "dev"
}

// EffectiveLogFormat returns the resolved log format ("json" or "text").
func (c Config) EffectiveLogFormat() string {
	if c.LogFormat != "" {
		return c.LogFormat
	}
	if c.AppEnv == "dev" {
		return "text"
	}
	return "json"
}

// isLoopbackAddr reports whether addr is host:port with a loopback host (localhost, 127.0.0.0/8, ::1) and a port.
func isLoopbackAddr(addr string) bool {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return false
	}
	if p, err := strconv.Atoi(port); err != nil || p < 1 || p > 65535 {
		return false
	}
	if host == "localhost" {
		return true
	}
	ip, err := netip.ParseAddr(host)
	return err == nil && ip.IsLoopback()
}

// HTTPAddr returns the listen address in ":<port>" form.
func (c Config) HTTPAddr() string {
	return fmt.Sprintf(":%d", c.HTTPPort)
}
