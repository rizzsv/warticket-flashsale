package idempotency

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

const (
	// HeaderKey is the request header carrying the client-generated idempotency key.
	HeaderKey = "Idempotency-Key"
	// HeaderReplayed is set to "true" on responses replayed from storage.
	HeaderReplayed = "Idempotent-Replayed"

	defaultMaxBodyBytes  int64 = 1 << 20 // 1 MiB, same bound as httpx.ReadJSON
	persistTimeout             = 5 * time.Second
	inProgressRetryAfter       = "1"
)

// excludedReplayHeaders lists hop-by-hop, transport-framed, and sensitive headers that must never be
// persisted into idempotency_keys or replayed across requests.
var excludedReplayHeaders = map[string]struct{}{
	"Connection":          {},
	"Content-Length":      {},
	"Date":                {},
	"Idempotent-Replayed": {},
	"Keep-Alive":          {},
	"Proxy-Authenticate":  {},
	"Proxy-Authorization": {},
	"Set-Cookie":          {},
	"Te":                  {},
	"Trailer":             {},
	"Transfer-Encoding":   {},
	"Upgrade":             {},
}

// UserIDFunc resolves the authenticated user for a request (keys are scoped per user).
type UserIDFunc func(r *http.Request) (uuid.UUID, bool)

// Middleware protects effectful routes with Idempotency-Key semantics.
type Middleware struct {
	store        Store
	userID       UserIDFunc
	log          *slog.Logger
	maxBodyBytes int64
}

// New builds a Middleware. userID must come from an authentication middleware that runs earlier.
func New(store Store, userID UserIDFunc, log *slog.Logger) *Middleware {
	if log == nil {
		log = slog.Default()
	}
	return &Middleware{store: store, userID: userID, log: log, maxBodyBytes: defaultMaxBodyBytes}
}

// Handler wraps next so it runs at most once per (user, Idempotency-Key, payload).
func (m *Middleware) Handler(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		uid, ok := m.userID(r)
		if !ok {
			httpx.WriteError(w, m.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
			return
		}

		rawKey := strings.TrimSpace(r.Header.Get(HeaderKey))
		if rawKey == "" {
			httpx.WriteError(w, m.log, http.StatusBadRequest, "IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key header is required")
			return
		}
		parsedKey, err := uuid.Parse(rawKey)
		if err != nil {
			httpx.WriteError(w, m.log, http.StatusBadRequest, "IDEMPOTENCY_KEY_INVALID", "Idempotency-Key must be a valid UUID")
			return
		}
		key := parsedKey.String()

		reqBody := r.Body
		if reqBody == nil {
			reqBody = http.NoBody
		}
		body, err := io.ReadAll(http.MaxBytesReader(w, reqBody, m.maxBodyBytes))
		if err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				httpx.WriteError(w, m.log, http.StatusRequestEntityTooLarge, "REQUEST_TOO_LARGE", "request body too large")
				return
			}
			httpx.WriteError(w, m.log, http.StatusBadRequest, "INVALID_REQUEST", "unable to read request body")
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))

		claim, err := m.store.Begin(r.Context(), uid, key, requestHash(r, body))
		if err != nil {
			m.log.Error("idempotency begin failed", slog.String("error", err.Error()))
			httpx.WriteError(w, m.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
			return
		}

		switch claim.Outcome {
		case OutcomeReplay:
			m.replay(w, claim.Response)
		case OutcomeInProgress:
			w.Header().Set("Retry-After", inProgressRetryAfter)
			httpx.WriteError(w, m.log, http.StatusConflict, "IDEMPOTENCY_IN_PROGRESS", "a request with this Idempotency-Key is still being processed")
		case OutcomeMismatch:
			httpx.WriteError(w, m.log, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED", "Idempotency-Key was already used with a different request")
		case OutcomeAcquired:
			m.execute(w, r, next, uid, key, claim.Token)
		}
	})
}

func (m *Middleware) execute(w http.ResponseWriter, r *http.Request, next http.Handler, uid uuid.UUID, key string, token uuid.UUID) {
	finished := false
	defer func(parent context.Context) {
		if finished {
			return
		}
		// Handler panicked or aborted: free the key so the client can retry, then let the panic propagate.
		m.release(parent, uid, key, token)
	}(r.Context())

	cw := newCaptureWriter(m.maxBodyBytes)
	next.ServeHTTP(cw, r)
	finished = true

	status := cw.statusCode()
	switch {
	case status >= http.StatusInternalServerError || cw.overflow:
		// 5xx is not deterministic and oversized bodies cannot be replayed faithfully: allow a retry.
		if cw.overflow {
			m.log.Warn("idempotent response too large to store, key released", slog.String("key", key))
		}
		m.release(r.Context(), uid, key, token)
	default:
		m.complete(r.Context(), uid, key, token, cw)
	}

	cw.flushTo(w, m.log)
}

func (m *Middleware) complete(parent context.Context, uid uuid.UUID, key string, token uuid.UUID, cw *captureWriter) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), persistTimeout)
	defer cancel()
	resp := Response{StatusCode: cw.statusCode(), Headers: cw.storedHeaders(), Body: cw.body.Bytes()}
	if err := m.store.Complete(ctx, uid, key, token, resp); err != nil {
		// The effect already happened; the client still gets its response. The key stays IN_PROGRESS until
		// it becomes stale, and domain-level unique constraints remain the last line of defense.
		m.log.Error("idempotency complete failed", slog.String("key", key), slog.String("error", err.Error()))
	}
}

func (m *Middleware) release(parent context.Context, uid uuid.UUID, key string, token uuid.UUID) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), persistTimeout)
	defer cancel()
	if err := m.store.Release(ctx, uid, key, token); err != nil {
		m.log.Error("idempotency release failed", slog.String("key", key), slog.String("error", err.Error()))
	}
}

func (m *Middleware) replay(w http.ResponseWriter, resp Response) {
	for name, values := range resp.Headers {
		canonical := http.CanonicalHeaderKey(name)
		if _, skip := excludedReplayHeaders[canonical]; skip {
			continue
		}
		w.Header().Del(canonical)
		for _, v := range values {
			w.Header().Add(canonical, v)
		}
	}
	w.Header().Set(HeaderReplayed, "true")
	w.WriteHeader(resp.StatusCode)
	if _, err := w.Write(resp.Body); err != nil {
		m.log.Warn("write replayed response", slog.String("error", err.Error()))
	}
}

// requestHash fingerprints method, request target and body. NUL separators prevent ambiguous concatenations.
func requestHash(r *http.Request, body []byte) string {
	h := sha256.New()
	h.Write([]byte(r.Method))
	h.Write([]byte{0})
	h.Write([]byte(r.URL.RequestURI()))
	h.Write([]byte{0})
	h.Write(body)
	return hex.EncodeToString(h.Sum(nil))
}

// captureWriter buffers a handler response so it can be stored before being sent.
type captureWriter struct {
	header   http.Header
	status   int
	body     bytes.Buffer
	limit    int64
	overflow bool
}

func newCaptureWriter(limit int64) *captureWriter {
	return &captureWriter{header: make(http.Header), limit: limit}
}

func (c *captureWriter) Header() http.Header { return c.header }

func (c *captureWriter) WriteHeader(status int) {
	if c.status == 0 {
		c.status = status
	}
}

func (c *captureWriter) Write(p []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	if int64(c.body.Len()+len(p)) > c.limit {
		c.overflow = true
	}
	return c.body.Write(p)
}

func (c *captureWriter) statusCode() int {
	if c.status == 0 {
		return http.StatusOK
	}
	return c.status
}

func (c *captureWriter) storedHeaders() http.Header {
	out := make(http.Header, len(c.header))
	for name, values := range c.header {
		canonical := http.CanonicalHeaderKey(name)
		if _, skip := excludedReplayHeaders[canonical]; skip {
			continue
		}
		copied := make([]string, len(values))
		copy(copied, values)
		out[canonical] = copied
	}
	return out
}

func (c *captureWriter) flushTo(w http.ResponseWriter, log *slog.Logger) {
	for name, values := range c.header {
		for _, v := range values {
			w.Header().Add(name, v)
		}
	}
	w.WriteHeader(c.statusCode())
	if _, err := w.Write(c.body.Bytes()); err != nil && log != nil {
		log.Warn("write response", slog.String("error", err.Error()))
	}
}
