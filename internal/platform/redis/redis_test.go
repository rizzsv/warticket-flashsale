package redis

import (
	"context"
	"strings"
	"testing"
	"time"
)

func TestNewValidationAndCredentialRedaction(t *testing.T) {
	t.Run("empty url fails fast", func(t *testing.T) {
		_, err := New(context.Background(), "", time.Second)
		if err == nil {
			t.Fatal("expected error for empty URL")
		}
	})

	t.Run("invalid url never leaks credentials", func(t *testing.T) {
		secret := "super-secret-redis-pass"
		_, err := New(context.Background(), "http://default:"+secret+"@localhost:6382/0", time.Second)
		if err == nil {
			t.Fatal("expected error for invalid scheme")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked credential: %v", err)
		}
	})

	t.Run("unreachable host returns error without leaking credentials", func(t *testing.T) {
		secret := "super-secret-redis-pass"
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		defer cancel()

		_, err := New(ctx, "redis://default:"+secret+"@127.0.0.1:59998/0", 200*time.Millisecond)
		if err == nil {
			t.Fatal("expected connection error for closed port")
		}
		if strings.Contains(err.Error(), secret) {
			t.Fatalf("error leaked credential: %v", err)
		}
		if !strings.Contains(err.Error(), "127.0.0.1:59998") {
			t.Fatalf("expected sanitized target in error, got: %v", err)
		}
	})
}

func TestPingNilClient(t *testing.T) {
	if err := Ping(context.Background(), nil); err == nil {
		t.Fatal("expected error when client is nil")
	}
}
