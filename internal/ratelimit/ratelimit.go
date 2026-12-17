// Package ratelimit limits requests per caller with a token bucket kept in Redis (W5-02, RIZ-35).
//
// Each rule has a bucket per caller: a logged-in user by user id, anyone else by client IP. The bucket holds up
// to Limit tokens and refills Limit tokens per Window, so a caller may burst Limit requests and then continues at
// Limit per Window. One Lua script reads, refills and takes a token atomically using Redis' own clock, so every
// API instance shares the same buckets. When Redis cannot be reached the limiter lets requests through (fail-open)
// and logs at ERROR; see docs/adr/004-rate-limiting.md.
package ratelimit

import (
	"context"
	_ "embed"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
)

//go:embed token_bucket.lua
var tokenBucketSource string

var tokenBucket = goredis.NewScript(tokenBucketSource)

// Rule is one limit: Limit requests per Window per caller, with a burst of Limit.
type Rule struct {
	// Name identifies the rule in Redis keys, logs and errors.
	Name   string
	Limit  int
	Window time.Duration
	// ByIP keys the bucket by client IP even when the caller is logged in.
	ByIP bool
}

// Validate reports whether the rule can be enforced.
func (r Rule) Validate() error {
	switch {
	case r.Name == "" || strings.ContainsAny(r.Name, ": "):
		return fmt.Errorf("rate limit rule name %q must be non-empty without spaces or colons", r.Name)
	case r.Limit < 1:
		return fmt.Errorf("rate limit rule %s: limit must be at least 1, got %d", r.Name, r.Limit)
	case r.Window < time.Second:
		return fmt.Errorf("rate limit rule %s: window must be at least 1s, got %s", r.Name, r.Window)
	}
	return nil
}

// Decision is the outcome of one request against a rule.
type Decision struct {
	Allowed bool
	Limit   int
	// Remaining is the number of whole requests the caller can still make right now.
	Remaining int
	// RetryAfter is how long until the next request is allowed; zero when this one was.
	RetryAfter time.Duration
	// Reset is how long until the bucket is full again.
	Reset time.Duration
}

// Limiter checks rules against buckets in Redis.
type Limiter struct {
	rdb goredis.Scripter
}

// NewLimiter returns a limiter backed by rdb.
func NewLimiter(rdb goredis.Scripter) *Limiter {
	return &Limiter{rdb: rdb}
}

// Allow takes one token from the caller's bucket for rule, if there is one.
func (l *Limiter) Allow(ctx context.Context, rule Rule, key string) (Decision, error) {
	res, err := tokenBucket.Run(ctx, l.rdb, []string{BucketKey(rule, key)}, rule.Limit, rule.Window.Microseconds()).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("rate limit %s: %w", rule.Name, err)
	}
	if len(res) != 4 {
		return Decision{}, fmt.Errorf("rate limit %s: unexpected script result %v", rule.Name, res)
	}
	return Decision{
		Allowed:    res[0] == 1,
		Limit:      rule.Limit,
		Remaining:  int(res[1]),
		RetryAfter: time.Duration(res[2]) * time.Microsecond,
		Reset:      time.Duration(res[3]) * time.Microsecond,
	}, nil
}

// BucketKey is the Redis hash holding a caller's bucket for rule.
func BucketKey(rule Rule, key string) string {
	return "rl:" + rule.Name + ":" + key
}

// unknownClient shares one bucket between requests whose client IP could not be determined (for instance a
// malformed X-Forwarded-For chain from a trusted proxy), so they are limited together instead of not at all.
const unknownClient = "ip:unknown"

// CallerKey picks the caller's bucket: "user:<id>" for a logged-in user unless the rule is per IP, otherwise
// "ip:<client IP>". The client IP is the one the router resolved (RemoteAddr, or X-Forwarded-For only through
// trusted proxies); headers are never read here.
func CallerKey(r *http.Request, rule Rule) string {
	if !rule.ByIP {
		if identity, ok := auth.UserFromContext(r.Context()); ok {
			return "user:" + identity.UserID.String()
		}
	}
	if ip := middleware.GetClientIP(r.Context()); ip != "" {
		return "ip:" + ip
	}
	return unknownClient
}
