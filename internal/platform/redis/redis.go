// Package redis manages the go-redis client lifecycle and readiness checks.
package redis

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"
)

// New creates a go-redis client from redisURL and verifies connectivity with Ping before returning.
func New(ctx context.Context, redisURL string, pingTimeout time.Duration) (*goredis.Client, error) {
	if strings.TrimSpace(redisURL) == "" {
		return nil, errors.New("redis url is empty")
	}

	opts, err := goredis.ParseURL(redisURL)
	if err != nil {
		return nil, fmt.Errorf("parse redis url (%s): invalid URL", sanitizeTarget(redisURL))
	}
	opts.ContextTimeoutEnabled = true

	client := goredis.NewClient(opts)

	if pingTimeout <= 0 {
		pingTimeout = 2 * time.Second
	}
	pingCtx, cancel := context.WithTimeout(ctx, pingTimeout)
	defer cancel()

	if err := client.Ping(pingCtx).Err(); err != nil {
		pingErr := fmt.Errorf("ping redis (%s): %w", sanitizeTarget(redisURL), err)
		if closeErr := client.Close(); closeErr != nil {
			return nil, errors.Join(pingErr, fmt.Errorf("close redis client: %w", closeErr))
		}
		return nil, pingErr
	}

	return client, nil
}

// Ping verifies that the Redis client can execute PING within ctx.
func Ping(ctx context.Context, client *goredis.Client) error {
	if client == nil {
		return errors.New("redis client is nil")
	}
	return client.Ping(ctx).Err()
}

func sanitizeTarget(rawURL string) string {
	u, err := url.Parse(rawURL)
	if err != nil || u.Host == "" {
		return "unknown-host"
	}
	return u.Host
}
