package postgres

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestNewValidationAndCredentialRedaction(t *testing.T) {
	t.Run("empty url fails fast", func(t *testing.T) {
		_, err := New(context.Background(), Config{})
		if err == nil {
			t.Fatal("expected error for empty URL")
		}
	})

	t.Run("invalid dsn never leaks credentials", func(t *testing.T) {
		secret := "super-secret-pg-pass"
		_, err := New(context.Background(), Config{
			URL: "http://user:" + secret + "@localhost:5432/warticket",
		})
		if err == nil {
			t.Fatal("expected error for invalid scheme")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked credential: %v", err)
		}
	})

	t.Run("unreachable host returns error without leaking credentials", func(t *testing.T) {
		secret := "super-secret-pg-pass"
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		_, err := New(ctx, Config{
			URL:         "postgres://warticket:" + secret + "@127.0.0.1:59999/warticket?sslmode=disable",
			MaxConns:    2,
			MinConns:    0,
			PingTimeout: 200 * time.Millisecond,
		})
		if err == nil {
			t.Fatal("expected connection error for closed port")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked credential: %v", err)
		}
		if !strings.Contains(err.Error(), "127.0.0.1:59999/warticket") {
			t.Fatalf("expected sanitized target in error, got: %v", err)
		}
	})
}

func TestPingNilPool(t *testing.T) {
	if err := Ping(context.Background(), nil); err == nil {
		t.Fatal("expected error when pool is nil")
	}
}
