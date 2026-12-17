package ratelimit

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5/middleware"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// Header names: RateLimit-Limit/-Remaining/-Reset follow the IETF draft "RateLimit header fields for HTTP"
// (the widely deployed three-field form); Retry-After is RFC 9110.
const (
	HeaderLimit      = "RateLimit-Limit"
	HeaderRemaining  = "RateLimit-Remaining"
	HeaderReset      = "RateLimit-Reset"
	HeaderRetryAfter = "Retry-After"
)

// ErrInvalidRule is returned by Middleware for a rule that cannot be enforced.
var ErrInvalidRule = errors.New("invalid rate limit rule")

// Middleware enforces rule on every request that reaches it. Allowed requests carry the RateLimit-* headers;
// a request over the limit gets 429 RATE_LIMITED with Retry-After. If Redis fails the request goes through
// without headers and the failure is logged at ERROR (fail-open, ADR-004).
func Middleware(l *Limiter, rule Rule, log *slog.Logger) (func(http.Handler) http.Handler, error) {
	if err := rule.Validate(); err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidRule, err)
	}
	if log == nil {
		log = slog.Default()
	}
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			d, err := l.Allow(r.Context(), rule, CallerKey(r, rule))
			if err != nil {
				log.Error("rate limiter unavailable, request allowed (fail-open)",
					slog.String("rule", rule.Name),
					slog.String("request_id", middleware.GetReqID(r.Context())),
					slog.String("error", err.Error()))
				next.ServeHTTP(w, r)
				return
			}
			h := w.Header()
			h.Set(HeaderLimit, strconv.Itoa(d.Limit))
			h.Set(HeaderRemaining, strconv.Itoa(d.Remaining))
			h.Set(HeaderReset, strconv.Itoa(ceilSeconds(d.Reset)))
			if !d.Allowed {
				retry := max(ceilSeconds(d.RetryAfter), 1)
				h.Set(HeaderRetryAfter, strconv.Itoa(retry))
				httpx.WriteError(w, log, http.StatusTooManyRequests, "RATE_LIMITED",
					fmt.Sprintf("too many requests, retry after %d seconds", retry),
					map[string]string{"rule": rule.Name, "retry_after_seconds": strconv.Itoa(retry)})
				return
			}
			next.ServeHTTP(w, r)
		})
	}, nil
}

func ceilSeconds(d time.Duration) int {
	if d <= 0 {
		return 0
	}
	return int(math.Ceil(d.Seconds()))
}
