// Package config loads and validates application configuration from environment variables.
package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
)

var validEnvs = []string{"dev", "staging", "prod"}

var validLogLevels = []string{"debug", "info", "warn", "error"}

var validLogFormats = []string{"", "json", "text"}

// Config holds the 12-factor application configuration loaded from environment variables.
type Config struct {
	AppEnv          string        `env:"APP_ENV,required,notEmpty"`
	HTTPPort        int           `env:"HTTP_PORT,required,notEmpty"`
	DatabaseURL     string        `env:"DATABASE_URL,required,notEmpty"`
	RedisURL        string        `env:"REDIS_URL,required,notEmpty"`
	AMQPURL         string        `env:"AMQP_URL,required,notEmpty"`
	JWTSecret       string        `env:"JWT_SECRET,required,notEmpty"`
	ReservationTTL  time.Duration `env:"RESERVATION_TTL" envDefault:"10m"`
	ShutdownTimeout time.Duration `env:"SHUTDOWN_TIMEOUT" envDefault:"15s"`
	LogLevel        string        `env:"LOG_LEVEL" envDefault:"info"`
	LogFormat       string        `env:"LOG_FORMAT" envDefault:""`
}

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

	if err := cfg.validate(); err != nil {
		return Config{}, fmt.Errorf("validate config: %w", err)
	}

	return cfg, nil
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
	if c.ShutdownTimeout <= 0 {
		errs = append(errs, fmt.Errorf("SHUTDOWN_TIMEOUT must be positive, got %s", c.ShutdownTimeout))
	}
	if !slices.Contains(validLogLevels, c.LogLevel) {
		errs = append(errs, fmt.Errorf("LOG_LEVEL must be one of %v, got %q", validLogLevels, c.LogLevel))
	}
	if !slices.Contains(validLogFormats, c.LogFormat) {
		errs = append(errs, fmt.Errorf("LOG_FORMAT must be one of [json text] when set, got %q", c.LogFormat))
	}

	return errors.Join(errs...)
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

// HTTPAddr returns the listen address in ":<port>" form.
func (c Config) HTTPAddr() string {
	return fmt.Sprintf(":%d", c.HTTPPort)
}
