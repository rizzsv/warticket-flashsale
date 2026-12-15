//go:build integration

package redis

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var testRedis *testutil.RedisEnv

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	env, err := testutil.StartRedis(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start redis testcontainer: %v\n", err)
		os.Exit(1)
	}
	testRedis = env

	code := m.Run()

	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if closeErr := testRedis.Close(closeCtx); closeErr != nil {
		fmt.Fprintf(os.Stderr, "close redis testcontainer: %v\n", closeErr)
	}
	closeCancel()
	os.Exit(code)
}

func TestIntegrationRedisClient(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	client, err := New(ctx, testRedis.URL, 2*time.Second)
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
