package config

import (
	"strings"
	"testing"
	"time"
)

func validBaseEnv() map[string]string {
	return map[string]string{
		"APP_ENV":      "dev",
		"HTTP_PORT":    "8080",
		"DATABASE_URL": "postgres://warticket:warticket@localhost:5432/warticket?sslmode=disable",
		"REDIS_URL":    "redis://localhost:6379/0",
		"AMQP_URL":     "amqp://guest:guest@localhost:5672/",
		"JWT_SECRET":   "dev-only-secret-change-me",
	}
}

func TestParse(t *testing.T) {
	tests := []struct {
		name        string
		mutate      func(map[string]string)
		wantErr     bool
		errContains string
		assertCfg   func(t *testing.T, cfg Config)
	}{
		{
			name: "valid env with defaults",
			assertCfg: func(t *testing.T, cfg Config) {
				t.Helper()
				if cfg.AppEnv != "dev" {
					t.Errorf("expected AppEnv dev, got %q", cfg.AppEnv)
				}
				if cfg.HTTPPort != 8080 {
					t.Errorf("expected HTTPPort 8080, got %d", cfg.HTTPPort)
				}
				if cfg.ReservationTTL != 10*time.Minute {
					t.Errorf("expected ReservationTTL 10m, got %s", cfg.ReservationTTL)
				}
				if cfg.ReconcileInterval != time.Minute {
					t.Errorf("expected ReconcileInterval 1m (W3-05: missing key restored within a minute), got %s", cfg.ReconcileInterval)
				}
				if cfg.OutboxPollInterval != 500*time.Millisecond || cfg.OutboxBatchSize != 100 ||
					cfg.OutboxPublishTimeout != 5*time.Second || cfg.OutboxRetention != 7*24*time.Hour ||
					cfg.OutboxCleanupInterval != time.Hour {
					t.Errorf("unexpected outbox relay defaults (W4-03: 500ms poll, batch 100, 7 days retention): %+v", cfg)
				}
				if cfg.SMTPHost != "localhost" || cfg.SMTPPort != 1025 || cfg.SMTPFrom != "WarTicket <tiket@warticket.local>" ||
					cfg.SMTPTLSPolicy != "opportunistic" || cfg.SMTPTimeout != 10*time.Second || cfg.TicketEmailLease != 2*time.Minute {
					t.Errorf("unexpected SMTP defaults (W4-04: Mailpit on localhost:1025): %+v", cfg)
				}
				if len(cfg.MQRetryDelays) != 3 || cfg.MQRetryDelays[0] != 5*time.Second || cfg.MQRetryDelays[1] != 30*time.Second ||
					cfg.MQRetryDelays[2] != 2*time.Minute {
					t.Errorf("unexpected MQ_RETRY_DELAYS default (W4-06: 5s, 30s, 2m), got %v", cfg.MQRetryDelays)
				}
				if cfg.RateLimitReservation.String() != "5/1m0s" || cfg.RateLimitQueueJoin.String() != "10/1m0s" ||
					cfg.RateLimitCatalog.String() != "60/1m0s" || len(cfg.TrustedProxies) != 0 || cfg.PprofAddr != "" {
					t.Errorf("unexpected rate limit defaults (RIZ-35: 5/min, 10/min, 60/min, no proxy), got %s %s %s %q",
						cfg.RateLimitReservation, cfg.RateLimitQueueJoin, cfg.RateLimitCatalog, cfg.TrustedProxies)
				}
				if cfg.QueueAdmitRate != 50 || cfg.QueueAdmitInterval != time.Second || cfg.QueueAdmissionTTL != 5*time.Minute {
					t.Errorf("unexpected waiting room defaults (W5-01), got %d %s %s", cfg.QueueAdmitRate, cfg.QueueAdmitInterval,
						cfg.QueueAdmissionTTL)
				}
				if cfg.SweeperInterval != 5*time.Second {
					t.Errorf("expected SweeperInterval 5s, got %s", cfg.SweeperInterval)
				}
				if cfg.SweeperBatchSize != 100 {
					t.Errorf("expected SweeperBatchSize 100, got %d", cfg.SweeperBatchSize)
				}
				if cfg.IdempotencyTTL != 24*time.Hour || cfg.IdempotencyLockTimeout != time.Minute || cfg.IdempotencyCleanupInterval != time.Hour {
					t.Errorf("unexpected idempotency defaults: %s/%s/%s", cfg.IdempotencyTTL, cfg.IdempotencyLockTimeout, cfg.IdempotencyCleanupInterval)
				}
				if cfg.OrderPaymentTTL != 15*time.Minute || cfg.PaymentTimeout != 5*time.Second {
					t.Errorf("unexpected checkout defaults: ttl=%s timeout=%s", cfg.OrderPaymentTTL, cfg.PaymentTimeout)
				}
				if cfg.PaymentBaseURL != "http://localhost:8090" || cfg.PaymentCallbackURL != "http://localhost:8082/v1/webhooks/payment" {
					t.Errorf("unexpected payment url defaults: %q %q", cfg.PaymentBaseURL, cfg.PaymentCallbackURL)
				}
				if cfg.ShutdownTimeout != 15*time.Second {
					t.Errorf("expected ShutdownTimeout 15s, got %s", cfg.ShutdownTimeout)
				}
				if cfg.LogLevel != "info" {
					t.Errorf("expected LogLevel info, got %q", cfg.LogLevel)
				}
				if cfg.EffectiveLogFormat() != "text" {
					t.Errorf("expected EffectiveLogFormat text for dev, got %q", cfg.EffectiveLogFormat())
				}
				if cfg.DBMaxConns != 10 || cfg.DBMinConns != 2 {
					t.Errorf("expected DB pool defaults 10/2, got %d/%d", cfg.DBMaxConns, cfg.DBMinConns)
				}
				if cfg.ReadinessTimeout != time.Second {
					t.Errorf("expected ReadinessTimeout 1s, got %s", cfg.ReadinessTimeout)
				}
			},
		},
		{
			name: "valid prod env with custom overrides",
			mutate: func(m map[string]string) {
				m["APP_ENV"] = "prod"
				m["HTTP_PORT"] = "9090"
				m["RESERVATION_TTL"] = "5m"
				m["SHUTDOWN_TIMEOUT"] = "20s"
				m["LOG_LEVEL"] = "warn"
			},
			assertCfg: func(t *testing.T, cfg Config) {
				t.Helper()
				if cfg.IsDev() {
					t.Error("expected IsDev false in prod")
				}
				if cfg.EffectiveLogFormat() != "json" {
					t.Errorf("expected EffectiveLogFormat json in prod, got %q", cfg.EffectiveLogFormat())
				}
				if cfg.ReservationTTL != 5*time.Minute {
					t.Errorf("expected ReservationTTL 5m, got %s", cfg.ReservationTTL)
				}
				if cfg.ShutdownTimeout != 20*time.Second {
					t.Errorf("expected ShutdownTimeout 20s, got %s", cfg.ShutdownTimeout)
				}
			},
		},
		{
			name: "missing DATABASE_URL",
			mutate: func(m map[string]string) {
				delete(m, "DATABASE_URL")
			},
			wantErr:     true,
			errContains: "DATABASE_URL",
		},
		{
			name: "empty JWT_SECRET",
			mutate: func(m map[string]string) {
				m["JWT_SECRET"] = ""
			},
			wantErr:     true,
			errContains: "JWT_SECRET",
		},
		{
			name: "missing AMQP_URL",
			mutate: func(m map[string]string) {
				delete(m, "AMQP_URL")
			},
			wantErr:     true,
			errContains: "AMQP_URL",
		},
		{
			name: "invalid APP_ENV",
			mutate: func(m map[string]string) {
				m["APP_ENV"] = "local"
			},
			wantErr:     true,
			errContains: "APP_ENV",
		},
		{
			name: "invalid HTTP_PORT out of range",
			mutate: func(m map[string]string) {
				m["HTTP_PORT"] = "70000"
			},
			wantErr:     true,
			errContains: "HTTP_PORT",
		},
		{
			name: "invalid RESERVATION_TTL non-positive",
			mutate: func(m map[string]string) {
				m["RESERVATION_TTL"] = "0s"
			},
			wantErr:     true,
			errContains: "RESERVATION_TTL",
		},
		{
			name: "invalid LOG_LEVEL",
			mutate: func(m map[string]string) {
				m["LOG_LEVEL"] = "verbose"
			},
			wantErr:     true,
			errContains: "LOG_LEVEL",
		},
		{
			name: "invalid LOG_FORMAT",
			mutate: func(m map[string]string) {
				m["LOG_FORMAT"] = "xml"
			},
			wantErr:     true,
			errContains: "LOG_FORMAT",
		},
		{
			name: "invalid IDEMPOTENCY_TTL non-positive",
			mutate: func(m map[string]string) {
				m["IDEMPOTENCY_TTL"] = "0s"
			},
			wantErr:     true,
			errContains: "IDEMPOTENCY_TTL",
		},
		{
			name: "invalid IDEMPOTENCY_LOCK_TIMEOUT non-positive",
			mutate: func(m map[string]string) {
				m["IDEMPOTENCY_LOCK_TIMEOUT"] = "-1s"
			},
			wantErr:     true,
			errContains: "IDEMPOTENCY_LOCK_TIMEOUT",
		},
		{
			name: "invalid IDEMPOTENCY_CLEANUP_INTERVAL non-positive",
			mutate: func(m map[string]string) {
				m["IDEMPOTENCY_CLEANUP_INTERVAL"] = "0s"
			},
			wantErr:     true,
			errContains: "IDEMPOTENCY_CLEANUP_INTERVAL",
		},
		{
			name: "invalid ORDER_PAYMENT_TTL non-positive",
			mutate: func(m map[string]string) {
				m["ORDER_PAYMENT_TTL"] = "0s"
			},
			wantErr:     true,
			errContains: "ORDER_PAYMENT_TTL",
		},
		{
			name: "invalid PAYMENT_TIMEOUT non-positive",
			mutate: func(m map[string]string) {
				m["PAYMENT_TIMEOUT"] = "0s"
			},
			wantErr:     true,
			errContains: "PAYMENT_TIMEOUT",
		},
		{
			name: "invalid PAYMENT_BASE_URL not absolute",
			mutate: func(m map[string]string) {
				m["PAYMENT_BASE_URL"] = "localhost:8090"
			},
			wantErr:     true,
			errContains: "PAYMENT_BASE_URL",
		},
		{
			name: "invalid PAYMENT_CALLBACK_URL scheme",
			mutate: func(m map[string]string) {
				m["PAYMENT_CALLBACK_URL"] = "ftp://api/v1/webhooks/payment"
			},
			wantErr:     true,
			errContains: "PAYMENT_CALLBACK_URL",
		},
		{
			name: "invalid SWEEPER_INTERVAL non-positive",
			mutate: func(m map[string]string) {
				m["SWEEPER_INTERVAL"] = "0s"
			},
			wantErr:     true,
			errContains: "SWEEPER_INTERVAL",
		},
		{
			name: "invalid OUTBOX_POLL_INTERVAL 0s",
			mutate: func(m map[string]string) {
				m["OUTBOX_POLL_INTERVAL"] = "0s"
			},
			wantErr:     true,
			errContains: "OUTBOX_POLL_INTERVAL",
		},
		{
			name: "invalid OUTBOX_PUBLISH_TIMEOUT -1s",
			mutate: func(m map[string]string) {
				m["OUTBOX_PUBLISH_TIMEOUT"] = "-1s"
			},
			wantErr:     true,
			errContains: "OUTBOX_PUBLISH_TIMEOUT",
		},
		{
			name: "invalid OUTBOX_RETENTION 0s",
			mutate: func(m map[string]string) {
				m["OUTBOX_RETENTION"] = "0s"
			},
			wantErr:     true,
			errContains: "OUTBOX_RETENTION",
		},
		{
			name: "invalid OUTBOX_CLEANUP_INTERVAL 0s",
			mutate: func(m map[string]string) {
				m["OUTBOX_CLEANUP_INTERVAL"] = "0s"
			},
			wantErr:     true,
			errContains: "OUTBOX_CLEANUP_INTERVAL",
		},
		{
			name: "MQ_RETRY_DELAYS not increasing",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "5s,5s"
			},
			wantErr:     true,
			errContains: "MQ_RETRY_DELAYS",
		},
		{
			name: "MQ_RETRY_DELAYS too short",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "50ms"
			},
			wantErr:     true,
			errContains: "MQ_RETRY_DELAYS",
		},
		{
			name: "MQ_RETRY_DELAYS too long",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "5s,2h"
			},
			wantErr:     true,
			errContains: "MQ_RETRY_DELAYS",
		},
		{
			name: "MQ_RETRY_DELAYS too many",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "1s,2s,3s,4s,5s,6s"
			},
			wantErr:     true,
			errContains: "MQ_RETRY_DELAYS",
		},
		{
			name: "QUEUE_ADMIT_RATE zero",
			mutate: func(m map[string]string) {
				m["QUEUE_ADMIT_RATE"] = "0"
			},
			wantErr:     true,
			errContains: "QUEUE_ADMIT_RATE must be between 1 and 100000",
		},
		{
			name: "QUEUE_ADMIT_RATE too high",
			mutate: func(m map[string]string) {
				m["QUEUE_ADMIT_RATE"] = "100001"
			},
			wantErr:     true,
			errContains: "QUEUE_ADMIT_RATE must be between 1 and 100000",
		},
		{
			name: "QUEUE_ADMIT_INTERVAL too short",
			mutate: func(m map[string]string) {
				m["QUEUE_ADMIT_INTERVAL"] = "5ms"
			},
			wantErr:     true,
			errContains: "QUEUE_ADMIT_INTERVAL must be between 10ms and 1m",
		},
		{
			name: "QUEUE_ADMISSION_TTL too short",
			mutate: func(m map[string]string) {
				m["QUEUE_ADMISSION_TTL"] = "5s"
			},
			wantErr:     true,
			errContains: "QUEUE_ADMISSION_TTL must be between 10s and 1h",
		},
		{
			name: "custom waiting room settings",
			mutate: func(m map[string]string) {
				m["QUEUE_ADMIT_RATE"] = "250"
				m["QUEUE_ADMIT_INTERVAL"] = "200ms"
				m["QUEUE_ADMISSION_TTL"] = "90s"
			},
			assertCfg: func(t *testing.T, cfg Config) {
				if cfg.QueueAdmitRate != 250 || cfg.QueueAdmitInterval != 200*time.Millisecond || cfg.QueueAdmissionTTL != 90*time.Second {
					t.Errorf("waiting room settings not applied: %d %s %s", cfg.QueueAdmitRate, cfg.QueueAdmitInterval, cfg.QueueAdmissionTTL)
				}
			},
		},
		{
			name: "RATE_LIMIT_RESERVATION without window",
			mutate: func(m map[string]string) {
				m["RATE_LIMIT_RESERVATION"] = "5"
			},
			wantErr:     true,
			errContains: "must look like <requests>/<window>",
		},
		{
			name: "RATE_LIMIT_QUEUE_JOIN zero",
			mutate: func(m map[string]string) {
				m["RATE_LIMIT_QUEUE_JOIN"] = "0/1m"
			},
			wantErr:     true,
			errContains: "RATE_LIMIT_QUEUE_JOIN must allow 1 to 1000000 requests",
		},
		{
			name: "RATE_LIMIT_CATALOG window too short",
			mutate: func(m map[string]string) {
				m["RATE_LIMIT_CATALOG"] = "60/500ms"
			},
			wantErr:     true,
			errContains: "RATE_LIMIT_CATALOG must allow",
		},
		{
			name: "RATE_LIMIT_CATALOG bad window",
			mutate: func(m map[string]string) {
				m["RATE_LIMIT_CATALOG"] = "60/minute"
			},
			wantErr:     true,
			errContains: "window must be a duration",
		},
		{
			name: "TRUSTED_PROXIES not a CIDR",
			mutate: func(m map[string]string) {
				m["TRUSTED_PROXIES"] = "10.0.0.0/8,proxy.local"
			},
			wantErr:     true,
			errContains: "TRUSTED_PROXIES must list CIDR prefixes",
		},
		{
			name: "PPROF_ADDR on every interface",
			mutate: func(m map[string]string) {
				m["PPROF_ADDR"] = ":6060"
			},
			wantErr:     true,
			errContains: "PPROF_ADDR must be a loopback host:port",
		},
		{
			name: "PPROF_ADDR on a private address",
			mutate: func(m map[string]string) {
				m["PPROF_ADDR"] = "10.0.0.5:6060"
			},
			wantErr:     true,
			errContains: "PPROF_ADDR must be a loopback host:port",
		},
		{
			name: "PPROF_ADDR without a port",
			mutate: func(m map[string]string) {
				m["PPROF_ADDR"] = "127.0.0.1"
			},
			wantErr:     true,
			errContains: "PPROF_ADDR must be a loopback host:port",
		},
		{
			name: "PPROF_ADDR on 0.0.0.0",
			mutate: func(m map[string]string) {
				m["PPROF_ADDR"] = "0.0.0.0:6060"
			},
			wantErr:     true,
			errContains: "PPROF_ADDR must be a loopback host:port",
		},
		{
			name: "PPROF_ADDR on loopback",
			mutate: func(m map[string]string) {
				m["PPROF_ADDR"] = "[::1]:6061"
			},
			assertCfg: func(t *testing.T, cfg Config) {
				if cfg.PprofAddr != "[::1]:6061" {
					t.Errorf("PPROF_ADDR = %q", cfg.PprofAddr)
				}
			},
		},
		{
			name: "custom rate limits and trusted proxies",
			mutate: func(m map[string]string) {
				m["RATE_LIMIT_RESERVATION"] = " 20 / 30s "
				m["TRUSTED_PROXIES"] = " 10.0.0.0/8, ,::1/128"
			},
			assertCfg: func(t *testing.T, cfg Config) {
				if cfg.RateLimitReservation != (RateRule{Limit: 20, Window: 30 * time.Second}) {
					t.Errorf("RATE_LIMIT_RESERVATION = %s", cfg.RateLimitReservation)
				}
				if len(cfg.TrustedProxies) != 2 || cfg.TrustedProxies[0] != "10.0.0.0/8" || cfg.TrustedProxies[1] != "::1/128" {
					t.Errorf("TRUSTED_PROXIES = %q", cfg.TrustedProxies)
				}
			},
		},
		{
			name: "TICKET_EMAIL_LEASE not shorter than the retries",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "5s,30s,2m"
				m["TICKET_EMAIL_LEASE"] = "2m35s"
			},
			wantErr:     true,
			errContains: "TICKET_EMAIL_LEASE must be shorter than the sum of MQ_RETRY_DELAYS",
		},
		{
			name: "empty MQ_RETRY_DELAYS means the default",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = ""
			},
			assertCfg: func(t *testing.T, cfg Config) {
				t.Helper()
				if len(cfg.MQRetryDelays) != 3 {
					t.Errorf("MQRetryDelays = %v, want the 3 defaults", cfg.MQRetryDelays)
				}
			},
		},
		{
			name: "MQ_RETRY_DELAYS not a duration",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "5s,soon"
			},
			wantErr:     true,
			errContains: "MQRetryDelays", // the env library names the field
		},
		{
			name: "custom MQ_RETRY_DELAYS",
			mutate: func(m map[string]string) {
				m["MQ_RETRY_DELAYS"] = "250ms,1s"
				m["SMTP_TIMEOUT"] = "500ms"
				m["TICKET_EMAIL_LEASE"] = "1s"
			},
			assertCfg: func(t *testing.T, cfg Config) {
				t.Helper()
				if len(cfg.MQRetryDelays) != 2 || cfg.MQRetryDelays[0] != 250*time.Millisecond || cfg.MQRetryDelays[1] != time.Second {
					t.Errorf("MQRetryDelays = %v", cfg.MQRetryDelays)
				}
			},
		},
		{
			name: "invalid OUTBOX_BATCH_SIZE 0",
			mutate: func(m map[string]string) {
				m["OUTBOX_BATCH_SIZE"] = "0"
			},
			wantErr:     true,
			errContains: "OUTBOX_BATCH_SIZE",
		},
		{
			name: "invalid OUTBOX_BATCH_SIZE 1001",
			mutate: func(m map[string]string) {
				m["OUTBOX_BATCH_SIZE"] = "1001"
			},
			wantErr:     true,
			errContains: "OUTBOX_BATCH_SIZE",
		},
		{
			name: "empty SMTP_HOST",
			mutate: func(m map[string]string) {
				m["SMTP_HOST"] = " "
			},
			wantErr:     true,
			errContains: "SMTP_HOST",
		},
		{
			name: "invalid SMTP_PORT",
			mutate: func(m map[string]string) {
				m["SMTP_PORT"] = "70000"
			},
			wantErr:     true,
			errContains: "SMTP_PORT",
		},
		{
			name: "invalid SMTP_FROM",
			mutate: func(m map[string]string) {
				m["SMTP_FROM"] = "not-an-address"
			},
			wantErr:     true,
			errContains: "SMTP_FROM",
		},
		{
			name: "invalid SMTP_TLS_POLICY",
			mutate: func(m map[string]string) {
				m["SMTP_TLS_POLICY"] = "starttls"
			},
			wantErr:     true,
			errContains: "SMTP_TLS_POLICY",
		},
		{
			name: "TICKET_EMAIL_LEASE not longer than SMTP_TIMEOUT",
			mutate: func(m map[string]string) {
				m["TICKET_EMAIL_LEASE"] = "10s"
			},
			wantErr:     true,
			errContains: "TICKET_EMAIL_LEASE",
		},
		{
			name: "invalid RECONCILE_INTERVAL non-positive",
			mutate: func(m map[string]string) {
				m["RECONCILE_INTERVAL"] = "0s"
			},
			wantErr:     true,
			errContains: "RECONCILE_INTERVAL",
		},
		{
			name: "invalid SWEEPER_BATCH_SIZE less than 1",
			mutate: func(m map[string]string) {
				m["SWEEPER_BATCH_SIZE"] = "0"
			},
			wantErr:     true,
			errContains: "SWEEPER_BATCH_SIZE",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			envMap := validBaseEnv()
			if tc.mutate != nil {
				tc.mutate(envMap)
			}

			cfg, err := Parse(envMap)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil", tc.errContains)
				}
				if !strings.Contains(err.Error(), tc.errContains) {
					t.Fatalf("expected error containing %q, got %q", tc.errContains, err.Error())
				}
				return
			}

			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tc.assertCfg != nil {
				tc.assertCfg(t, cfg)
			}
		})
	}
}
