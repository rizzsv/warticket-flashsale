// Package stock provides atomic Redis Lua stock reservation, quota-capped release,
// idempotent release, warm-up (SET NX) and relative correction for reconciliation.
//
// Why Lua scripts instead of WATCH/MULTI/EXEC:
// Under flash-sale contention (1,000+ concurrent requests targeting a single ticket
// category key), WATCH/MULTI/EXEC fails optimistically and forces repeated retry loops
// (thundering herd / livelock). Redis executes Lua scripts atomically in a single step
// with one network round-trip (cached via EVALSHA by redis.NewScript). See ADR-002.
package stock

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"
)

const (
	codeSoldOut        int64 = -1
	codeNotInitialized int64 = -2
	codeInvalidArgs    int64 = -3
	codeAlreadyDone    int64 = -4

	defaultReleaseMarkerTTL = 24 * time.Hour
)

var (
	// ErrSoldOut indicates remaining stock is smaller than the requested quantity.
	ErrSoldOut = errors.New("ticket category sold out")
	// ErrStockNotInitialized indicates the Redis stock key has not been warmed up yet.
	ErrStockNotInitialized = errors.New("stock key not initialized in redis")
	// ErrInvalidQuantity indicates qty or quota arguments are non-positive.
	ErrInvalidQuantity = errors.New("invalid stock quantity or quota")
)

//go:embed scripts/reserve.lua
var reserveLua string

//go:embed scripts/release.lua
var releaseLua string

//go:embed scripts/release_once.lua
var releaseOnceLua string

//go:embed scripts/adjust.lua
var adjustLua string

var (
	reserveScript     = goredis.NewScript(reserveLua)
	releaseScript     = goredis.NewScript(releaseLua)
	releaseOnceScript = goredis.NewScript(releaseOnceLua)
	adjustScript      = goredis.NewScript(adjustLua)
)

// Store defines atomic ticket stock operations.
type Store interface {
	WarmUp(ctx context.Context, categoryID uuid.UUID, available int32) (bool, error)
	Reserve(ctx context.Context, categoryID uuid.UUID, qty int32) (int32, error)
	Release(ctx context.Context, categoryID uuid.UUID, qty, quota int32) (int32, error)
	ReleaseOnce(ctx context.Context, categoryID, reservationID uuid.UUID, qty, quota int32) (int32, bool, error)
	GetRemaining(ctx context.Context, categoryID uuid.UUID) (int32, bool, error)
}

// RedisStore implements Store backed by Redis Lua scripts loaded via redis.NewScript (EVALSHA).
type RedisStore struct {
	client           *goredis.Client
	releaseMarkerTTL time.Duration
}

// NewRedisStore constructs a RedisStore using client.
func NewRedisStore(client *goredis.Client) *RedisStore {
	return &RedisStore{
		client:           client,
		releaseMarkerTTL: defaultReleaseMarkerTTL,
	}
}

// Key returns the canonical Redis key for a ticket category's remaining stock.
func Key(categoryID uuid.UUID) string {
	return "stock:" + categoryID.String()
}

// ReleaseMarkerKey returns the idempotency marker key preventing duplicate release for a reservation.
func ReleaseMarkerKey(reservationID uuid.UUID) string {
	return "released:" + reservationID.String()
}

// WarmUp initializes stock:{category_id} using SET ... NX so live running stock is never overwritten.
func (s *RedisStore) WarmUp(ctx context.Context, categoryID uuid.UUID, available int32) (bool, error) {
	if available < 0 {
		return false, ErrInvalidQuantity
	}
	_, err := s.client.SetArgs(ctx, Key(categoryID), available, goredis.SetArgs{Mode: "NX"}).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return false, nil
		}
		return false, fmt.Errorf("warmup stock %s: %w", categoryID, err)
	}
	return true, nil
}

// Reserve atomically checks remaining >= qty and decrements stock:{category_id} via Lua.
func (s *RedisStore) Reserve(ctx context.Context, categoryID uuid.UUID, qty int32) (int32, error) {
	if qty <= 0 {
		return 0, ErrInvalidQuantity
	}
	if os.Getenv("EXPERIMENT_RESERVE_GETSET") == "1" {
		return s.reserveGetSet(ctx, categoryID, qty)
	}
	raw, err := reserveScript.Run(ctx, s.client, []string{Key(categoryID)}, qty).Int64()
	if err != nil {
		return 0, fmt.Errorf("exec reserve lua for %s: %w", categoryID, err)
	}
	return mapReserveResult(raw)
}

// reserveGetSet is the EXPERIMENT of RIZ-37 (branch experiment/riz-37-no-lua-oversell, never merged): the check
// and the decrement are two separate commands, GET then SET, instead of one Lua script. Between them another
// request can read the same stock and both "take" the same ticket: the race the Lua script exists to prevent.
func (s *RedisStore) reserveGetSet(ctx context.Context, categoryID uuid.UUID, qty int32) (int32, error) {
	key := Key(categoryID)
	cur, err := s.client.Get(ctx, key).Int64()
	if errors.Is(err, goredis.Nil) {
		return 0, ErrStockNotInitialized
	}
	if err != nil {
		return 0, fmt.Errorf("get stock %s: %w", categoryID, err)
	}
	if cur < int64(qty) {
		return 0, ErrSoldOut
	}
	if err := s.client.Set(ctx, key, cur-int64(qty), 0).Err(); err != nil {
		return 0, fmt.Errorf("set stock %s: %w", categoryID, err)
	}
	return mapReserveResult(cur - int64(qty))
}

// Release atomically increments stock:{category_id} by qty capped at quota (used for compensating rollback).
func (s *RedisStore) Release(ctx context.Context, categoryID uuid.UUID, qty, quota int32) (int32, error) {
	if qty <= 0 || quota <= 0 {
		return 0, ErrInvalidQuantity
	}
	raw, err := releaseScript.Run(ctx, s.client, []string{Key(categoryID)}, qty, quota).Int64()
	if err != nil {
		return 0, fmt.Errorf("exec release lua for %s: %w", categoryID, err)
	}
	rem, _, err := mapReleaseResult(raw)
	return rem, err
}

// ReleaseOnce atomically increments stock:{category_id} at most once per reservationID, capped at quota.
// Returns (remaining, true, nil) when stock was released, or (0, false, nil) if already released.
func (s *RedisStore) ReleaseOnce(ctx context.Context, categoryID, reservationID uuid.UUID, qty, quota int32) (int32, bool, error) {
	if qty <= 0 || quota <= 0 {
		return 0, false, ErrInvalidQuantity
	}
	ttlSec := int64(s.releaseMarkerTTL.Seconds())
	if ttlSec <= 0 {
		ttlSec = int64(defaultReleaseMarkerTTL.Seconds())
	}
	raw, err := releaseOnceScript.Run(
		ctx,
		s.client,
		[]string{Key(categoryID), ReleaseMarkerKey(reservationID)},
		qty,
		quota,
		ttlSec,
	).Int64()
	if err != nil {
		return 0, false, fmt.Errorf("exec release_once lua for reservation %s: %w", reservationID, err)
	}
	return mapReleaseResult(raw)
}

// GetRemaining reads the current cached stock count from Redis (for catalog display only, never for mutating stock).
func (s *RedisStore) GetRemaining(ctx context.Context, categoryID uuid.UUID) (int32, bool, error) {
	val, err := s.client.Get(ctx, Key(categoryID)).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return 0, false, nil
		}
		return 0, false, fmt.Errorf("get stock %s: %w", categoryID, err)
	}
	parsed, err := strconv.ParseInt(val, 10, 32)
	if err != nil {
		return 0, false, fmt.Errorf("parse stock %s: %w", categoryID, err)
	}
	return int32(parsed), true, nil
}

// Adjust atomically adds delta (non-zero, either sign) to stock:{category_id}, clamped to [0, quota], and returns
// the new value. It is relative on purpose: a reservation or release that lands between the caller's read and
// this call is kept instead of overwritten (reconciliation, W3-05). A missing key is ErrStockNotInitialized.
func (s *RedisStore) Adjust(ctx context.Context, categoryID uuid.UUID, delta, quota int32) (int32, error) {
	if delta == 0 || quota <= 0 {
		return 0, ErrInvalidQuantity
	}
	res, err := adjustScript.Run(ctx, s.client, []string{Key(categoryID)}, delta, quota).Int64()
	if err != nil {
		return 0, fmt.Errorf("adjust stock %s: %w", categoryID, err)
	}
	switch res {
	case codeNotInitialized:
		return 0, ErrStockNotInitialized
	case codeInvalidArgs:
		return 0, ErrInvalidQuantity
	}
	if res < 0 || res > math.MaxInt32 {
		return 0, fmt.Errorf("unexpected adjust result %d", res)
	}
	return int32(res), nil
}

func mapReserveResult(res int64) (int32, error) {
	switch res {
	case codeSoldOut:
		return 0, ErrSoldOut
	case codeNotInitialized:
		return 0, ErrStockNotInitialized
	case codeInvalidArgs:
		return 0, ErrInvalidQuantity
	default:
		if res < 0 || res > math.MaxInt32 {
			return 0, fmt.Errorf("unexpected reserve lua result: %d", res)
		}
		return int32(res), nil
	}
}

func mapReleaseResult(res int64) (int32, bool, error) {
	switch res {
	case codeNotInitialized:
		return 0, false, ErrStockNotInitialized
	case codeInvalidArgs:
		return 0, false, ErrInvalidQuantity
	case codeAlreadyDone:
		return 0, false, nil
	default:
		if res < 0 || res > math.MaxInt32 {
			return 0, false, fmt.Errorf("unexpected release lua result: %d", res)
		}
		return int32(res), true, nil
	}
}
