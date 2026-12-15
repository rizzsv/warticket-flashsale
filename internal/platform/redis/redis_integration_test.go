//go:build integration

package redis

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestIntegrationRedisClient(t *testing.T) {
	redisURL := os.Getenv("REDIS_URL")
	if redisURL == "" {
		t.Fatal("REDIS_URL must be set for integration tests")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := New(ctx, redisURL, 2*time.Second)
	if err != nil {
		t.Fatalf("connect redis: %v", err)
	}
	defer func() {
		if closeErr := client.Close(); closeErr != nil {
			t.Errorf("close redis: %v", closeErr)
		}
	}()

	if err := Ping(ctx, client); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
}
