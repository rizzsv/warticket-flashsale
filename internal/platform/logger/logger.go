// Package logger constructs structured slog loggers from application configuration.
package logger

import (
	"io"
	"log/slog"
	"os"
)

// New creates a structured slog.Logger writing to stdout.
func New(service, env, level, format string) *slog.Logger {
	return NewWithWriter(os.Stdout, service, env, level, format)
}

// NewWithWriter creates a structured slog.Logger writing to the provided io.Writer.
func NewWithWriter(w io.Writer, service, env, level, format string) *slog.Logger {
	opts := &slog.HandlerOptions{
		Level: parseLevel(level),
	}

	var handler slog.Handler
	if format == "text" {
		handler = slog.NewTextHandler(w, opts)
	} else {
		handler = slog.NewJSONHandler(w, opts)
	}

	return slog.New(handler).With(
		slog.String("service", service),
		slog.String("env", env),
	)
}

func parseLevel(level string) slog.Level {
	switch level {
	case "debug":
		return slog.LevelDebug
	case "warn":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}
