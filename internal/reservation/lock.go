package reservation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

const compareAndDeleteLua = `
if redis.call('GET', KEYS[1]) == ARGV[1] then
	return redis.call('DEL', KEYS[1])
end
return 0
`

var unlockScript = goredis.NewScript(compareAndDeleteLua)

// Locker coordinates short-TTL per-user-per-event locks and reservation TTL keys.
type Locker interface {
	Acquire(ctx context.Context, key, token string, ttl time.Duration) (bool, error)
	Release(ctx context.Context, key, token string) error
	SetReservationTTLKey(ctx context.Context, reservationID uuid.UUID, ttl time.Duration) error
	DeleteReservationTTLKey(ctx context.Context, reservationID uuid.UUID) error
}

// RedisLocker implements Locker backed by Redis SET NX PX and Lua compare-and-delete.
type RedisLocker struct {
	client *goredis.Client
}

// NewRedisLocker constructs a RedisLocker using client.
func NewRedisLocker(client *goredis.Client) *RedisLocker {
	return &RedisLocker{client: client}
}

// UserEventLockKey returns the canonical lock key for a user + event pair.
func UserEventLockKey(userID, eventID uuid.UUID) string {
	return "lock:resv:" + userID.String() + ":" + eventID.String()
}

// HoldTTLKey returns the Redis key tracking a reservation's TTL window.
func HoldTTLKey(reservationID uuid.UUID) string {
	return "resv:" + reservationID.String()
}

// Acquire acquires a short-lived lock using SET key token NX PX ttl.
func (l *RedisLocker) Acquire(ctx context.Context, key, token string, ttl time.Duration) (bool, error) {
	_, err := l.client.SetArgs(ctx, key, token, goredis.SetArgs{
		Mode: "NX",
		TTL:  ttl,
	}).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return false, nil
		}
		return false, fmt.Errorf("acquire lock %s: %w", key, err)
	}
	return true, nil
}

// Release releases key only if its stored value still matches token (compare-and-delete).
func (l *RedisLocker) Release(ctx context.Context, key, token string) error {
	if err := unlockScript.Run(ctx, l.client, []string{key}, token).Err(); err != nil && !errors.Is(err, goredis.Nil) {
		return fmt.Errorf("release lock %s: %w", key, err)
	}
	return nil
}

// SetReservationTTLKey stores resv:{id} with ttl in Redis.
func (l *RedisLocker) SetReservationTTLKey(ctx context.Context, reservationID uuid.UUID, ttl time.Duration) error {
	if err := l.client.Set(ctx, HoldTTLKey(reservationID), "1", ttl).Err(); err != nil {
		return fmt.Errorf("set reservation ttl key %s: %w", reservationID, err)
	}
	return nil
}

// DeleteReservationTTLKey removes resv:{id} from Redis.
func (l *RedisLocker) DeleteReservationTTLKey(ctx context.Context, reservationID uuid.UUID) error {
	if err := l.client.Del(ctx, HoldTTLKey(reservationID)).Err(); err != nil {
		return fmt.Errorf("delete reservation ttl key %s: %w", reservationID, err)
	}
	return nil
}

// ReservationsInFlight reports whether any user currently holds the reservation lock for eventID. Reserve holds
// that lock from before it decrements Redis until after the HELD row is committed, so no lock means no
// reservation of the event is between those two steps. Used by stock reconciliation (W3-05) before it raises a
// counter. It scans the keyspace with SCAN, so it is meant for admin paths, not the hot path.
func (l *RedisLocker) ReservationsInFlight(ctx context.Context, eventID uuid.UUID) (bool, error) {
	pattern := "lock:resv:*:" + eventID.String()
	var cursor uint64
	for {
		keys, next, err := l.client.Scan(ctx, cursor, pattern, 500).Result()
		if err != nil {
			return false, fmt.Errorf("scan reservation locks: %w", err)
		}
		if len(keys) > 0 {
			return true, nil
		}
		if next == 0 {
			return false, nil
		}
		cursor = next
	}
}
