package ratelimit

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
)

// withClientIP runs the request through chi's client-IP middleware, as the router does.
func withClientIP(r *http.Request, remote string) *http.Request {
	r.RemoteAddr = remote
	var out *http.Request
	middleware.ClientIPFromRemoteAddr(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) { out = req })).
		ServeHTTP(httptest.NewRecorder(), r)
	return out
}

func TestCallerKey(t *testing.T) {
	user := uuid.MustParse("6f1c1f0e-8f5c-4a43-9f43-3e0d1c1e2a10")
	perUser := Rule{Name: "reservation", Limit: 5, Window: time.Minute}
	perIP := Rule{Name: "queue_join", Limit: 10, Window: time.Minute, ByIP: true}

	anon := withClientIP(httptest.NewRequest(http.MethodGet, "/", nil), "203.0.113.7:51234")
	loggedIn := anon.WithContext(auth.WithUser(anon.Context(), auth.Identity{UserID: user, Role: auth.RoleUser}))
	spoofed := httptest.NewRequest(http.MethodGet, "/", nil)
	spoofed.Header.Set("X-Forwarded-For", "198.51.100.1")
	spoofed.Header.Set("X-Real-IP", "198.51.100.2")
	spoofed = withClientIP(spoofed, "203.0.113.7:51234")
	noIP := httptest.NewRequest(http.MethodGet, "/", nil)

	for _, tc := range []struct {
		name string
		r    *http.Request
		rule Rule
		want string
	}{
		{"logged in, per-user rule", loggedIn, perUser, "user:" + user.String()},
		{"logged in, per-IP rule", loggedIn, perIP, "ip:203.0.113.7"},
		{"anonymous falls back to IP", anon, perUser, "ip:203.0.113.7"},
		{"proxy headers are ignored", spoofed, perIP, "ip:203.0.113.7"},
		{"no client IP shares one bucket", noIP, perIP, "ip:unknown"},
	} {
		if got := CallerKey(tc.r, tc.rule); got != tc.want {
			t.Errorf("%s: CallerKey = %q, want %q", tc.name, got, tc.want)
		}
	}
	if got := BucketKey(perUser, "user:"+user.String()); got != "rl:reservation:user:"+user.String() {
		t.Errorf("BucketKey = %q", got)
	}
}

func TestRuleValidate(t *testing.T) {
	ok := Rule{Name: "catalog", Limit: 60, Window: time.Minute}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid rule: %v", err)
	}
	for name, r := range map[string]Rule{
		"no name":      {Limit: 1, Window: time.Second},
		"colon":        {Name: "a:b", Limit: 1, Window: time.Second},
		"zero limit":   {Name: "x", Window: time.Second},
		"short window": {Name: "x", Limit: 1, Window: time.Millisecond},
	} {
		if err := r.Validate(); err == nil {
			t.Errorf("%s: no error", name)
		}
		if _, err := Middleware(NewLimiter(nil), r, nil); err == nil {
			t.Errorf("%s: Middleware accepted the rule", name)
		}
	}
}

func TestCeilSeconds(t *testing.T) {
	for d, want := range map[time.Duration]int{0: 0, -time.Second: 0, time.Microsecond: 1, time.Second: 1,
		1001 * time.Millisecond: 2, 12 * time.Second: 12} {
		if got := ceilSeconds(d); got != want {
			t.Errorf("ceilSeconds(%s) = %d, want %d", d, got, want)
		}
	}
}

// Redis unreachable: the request goes through, without rate limit headers, and the failure is logged at ERROR
// without the caller's key.
func TestMiddlewareFailsOpen(t *testing.T) {
	rdb := goredis.NewClient(&goredis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 200 * time.Millisecond})
	t.Cleanup(func() {
		if err := rdb.Close(); err != nil {
			t.Error(err)
		}
	})
	var logs bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&logs, nil))
	mw, err := Middleware(NewLimiter(rdb), Rule{Name: "reservation", Limit: 1, Window: time.Minute}, log)
	if err != nil {
		t.Fatal(err)
	}
	reached := 0
	h := mw(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { reached++; w.WriteHeader(http.StatusCreated) }))
	for range 3 {
		req := withClientIP(httptest.NewRequestWithContext(context.Background(), http.MethodPost, "/", nil), "203.0.113.9:4000")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusCreated || rec.Header().Get(HeaderLimit) != "" {
			t.Fatalf("fail-open: %d %v", rec.Code, rec.Header())
		}
	}
	if reached != 3 {
		t.Fatalf("handler reached %d times, want 3", reached)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("want one log line per request, got %d", len(lines))
	}
	var entry map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &entry); err != nil {
		t.Fatal(err)
	}
	if entry["level"] != "ERROR" || entry["rule"] != "reservation" || strings.Contains(logs.String(), "203.0.113.9") {
		t.Fatalf("log entry: %v", entry)
	}
}
