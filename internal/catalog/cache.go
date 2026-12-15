package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

// EventCache stores short-lived cached copies of EventDetail to absorb catalog read spikes.
type EventCache interface {
	Get(ctx context.Context, eventID uuid.UUID) (EventDetail, bool, error)
	Set(ctx context.Context, eventID uuid.UUID, detail EventDetail, ttl time.Duration) error
	Delete(ctx context.Context, eventID uuid.UUID) error
}

// RedisEventCache implements EventCache using Redis string keys with a short TTL.
type RedisEventCache struct {
	client *goredis.Client
}

// NewRedisEventCache creates a RedisEventCache backed by client.
func NewRedisEventCache(client *goredis.Client) *RedisEventCache {
	return &RedisEventCache{client: client}
}

func eventCacheKey(eventID uuid.UUID) string {
	return "cache:event:" + eventID.String()
}

// Get fetches a cached EventDetail from Redis.
func (c *RedisEventCache) Get(ctx context.Context, eventID uuid.UUID) (EventDetail, bool, error) {
	if c == nil || c.client == nil {
		return EventDetail{}, false, nil
	}
	raw, err := c.client.Get(ctx, eventCacheKey(eventID)).Bytes()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return EventDetail{}, false, nil
		}
		return EventDetail{}, false, fmt.Errorf("redis get event cache: %w", err)
	}
	var detail EventDetail
	if err := json.Unmarshal(raw, &detail); err != nil {
		return EventDetail{}, false, fmt.Errorf("unmarshal event cache: %w", err)
	}
	return detail, true, nil
}

// Set stores an EventDetail JSON snapshot in Redis with ttl.
func (c *RedisEventCache) Set(ctx context.Context, eventID uuid.UUID, detail EventDetail, ttl time.Duration) error {
	if c == nil || c.client == nil {
		return nil
	}
	raw, err := json.Marshal(detail)
	if err != nil {
		return fmt.Errorf("marshal event cache: %w", err)
	}
	if err := c.client.Set(ctx, eventCacheKey(eventID), raw, ttl).Err(); err != nil {
		return fmt.Errorf("redis set event cache: %w", err)
	}
	return nil
}

// Delete invalidates a cached EventDetail key.
func (c *RedisEventCache) Delete(ctx context.Context, eventID uuid.UUID) error {
	if c == nil || c.client == nil {
		return nil
	}
	if err := c.client.Del(ctx, eventCacheKey(eventID)).Err(); err != nil {
		return fmt.Errorf("redis del event cache: %w", err)
	}
	return nil
}
