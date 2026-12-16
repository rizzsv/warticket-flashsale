package paysim

import (
	"errors"
	"fmt"
	"time"

	"github.com/caarlos0/env/v11"

	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

// Config is the simulator configuration, read from the environment.
type Config struct {
	Port            int           `env:"PAYSIM_PORT" envDefault:"8090"`
	WebhookSecret   string        `env:"PAYMENT_WEBHOOK_SECRET,required,notEmpty"`
	AutoPay         bool          `env:"AUTO_PAY" envDefault:"false"`
	DuplicateRate   float64       `env:"DUPLICATE_RATE" envDefault:"0.1"`
	FailRate        float64       `env:"FAIL_RATE" envDefault:"0"`
	DelayMax        time.Duration `env:"DELAY_MAX" envDefault:"3s"`
	WebhookTimeout  time.Duration `env:"WEBHOOK_TIMEOUT" envDefault:"5s"`
	WebhookAttempts int           `env:"WEBHOOK_MAX_ATTEMPTS" envDefault:"5"`
	WebhookBackoff  time.Duration `env:"WEBHOOK_BACKOFF" envDefault:"500ms"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"15s"`
	LogLevel        string        `env:"LOG_LEVEL" envDefault:"info"`
	LogFormat       string        `env:"LOG_FORMAT" envDefault:"json"`
}

// LoadConfig reads and validates the environment.
func LoadConfig() (Config, error) {
	var c Config
	if err := env.Parse(&c); err != nil {
		return Config{}, fmt.Errorf("parse paysim config: %w", err)
	}
	return c, c.Validate()
}

// Validate reports every invalid field at once. It never echoes the secret.
func (c Config) Validate() error {
	var errs []error
	if c.Port < 1 || c.Port > 65535 {
		errs = append(errs, fmt.Errorf("PAYSIM_PORT must be between 1 and 65535, got %d", c.Port))
	}
	if len(c.WebhookSecret) < webhooksig.MinSecretBytes {
		errs = append(errs, fmt.Errorf("PAYMENT_WEBHOOK_SECRET must be at least %d bytes", webhooksig.MinSecretBytes))
	}
	for _, r := range []struct {
		name string
		rate float64
	}{{"DUPLICATE_RATE", c.DuplicateRate}, {"FAIL_RATE", c.FailRate}} {
		if !(r.rate >= 0 && r.rate <= 1) { // also rejects NaN
			errs = append(errs, fmt.Errorf("%s must be within [0,1], got %v", r.name, r.rate))
		}
	}
	if c.DelayMax < 0 {
		errs = append(errs, errors.New("DELAY_MAX must not be negative"))
	}
	if c.WebhookTimeout <= 0 || c.WebhookBackoff <= 0 || c.ShutdownTimeout <= 0 {
		errs = append(errs, errors.New("WEBHOOK_TIMEOUT, WEBHOOK_BACKOFF and SHUTDOWN_TIMEOUT must be positive"))
	}
	if c.WebhookAttempts < 1 || c.WebhookAttempts > 10 {
		errs = append(errs, fmt.Errorf("WEBHOOK_MAX_ATTEMPTS must be between 1 and 10, got %d", c.WebhookAttempts))
	}
	return errors.Join(errs...)
}

// Chaos returns the chaos settings of c.
func (c Config) Chaos() Chaos {
	return Chaos{AutoPay: c.AutoPay, FailRate: c.FailRate, DuplicateRate: c.DuplicateRate, DelayMax: c.DelayMax}
}

// DispatcherConfig returns the webhook delivery settings of c.
func (c Config) DispatcherConfig() DispatcherConfig {
	return DispatcherConfig{Timeout: c.WebhookTimeout, MaxAttempts: c.WebhookAttempts, BackoffBase: c.WebhookBackoff}
}
