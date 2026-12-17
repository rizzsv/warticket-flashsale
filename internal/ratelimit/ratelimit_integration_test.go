//go:build integration

package ratelimit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/google/uuid"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var rdb *testutil.RedisEnv

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	var err error
	rdb, err = testutil.StartRedis(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start redis: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Minute)
	if err := rdb.Container.Terminate(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "terminate redis: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

func quietLog() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func fresh(t *testing.T) {
	t.Helper()
	if err := rdb.Client.FlushDB(context.Background()).Err(); err != nil {
		t.Fatal(err)
	}
}

func allow(t *testing.T, l *Limiter, rule Rule, key string) Decision {
	t.Helper()
	d, err := l.Allow(context.Background(), rule, key)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// RIZ-35 AC1 at the limiter: 5 per minute → a burst of 5, the 6th refused until a token comes back (60 s / 5).
func TestIntegrationBurstThenRefused(t *testing.T) {
	fresh(t)
	l := NewLimiter(rdb.Client)
	rule := Rule{Name: "reservation", Limit: 5, Window: time.Minute}
	for i := range 5 {
		d := allow(t, l, rule, "user:a")
		if !d.Allowed || d.Remaining != 4-i || d.RetryAfter != 0 {
			t.Fatalf("request %d: %+v", i+1, d)
		}
	}
	d := allow(t, l, rule, "user:a")
	if d.Allowed || d.Remaining != 0 || d.RetryAfter <= 11*time.Second || d.RetryAfter > 12*time.Second ||
		d.Reset <= 59*time.Second || d.Reset > time.Minute {
		t.Fatalf("6th request: %+v", d)
	}
	ttl, err := rdb.Client.PTTL(context.Background(), BucketKey(rule, "user:a")).Result()
	if err != nil || ttl <= 0 || ttl > time.Minute+time.Second {
		t.Fatalf("bucket TTL %s, %v", ttl, err)
	}
	// Other callers and other rules have their own buckets.
	if d := allow(t, l, rule, "user:b"); !d.Allowed || d.Remaining != 4 {
		t.Fatalf("other user: %+v", d)
	}
	if d := allow(t, l, Rule{Name: "catalog", Limit: 60, Window: time.Minute}, "user:a"); !d.Allowed || d.Remaining != 59 {
		t.Fatalf("other rule: %+v", d)
	}
}

// RIZ-35 AC3: tokens come back at Limit per Window, measured with real time.
func TestIntegrationRefillsAtTheRate(t *testing.T) {
	fresh(t)
	l := NewLimiter(rdb.Client)
	rule := Rule{Name: "refill", Limit: 4, Window: 2 * time.Second} // one token every 500 ms
	for range 4 {
		allow(t, l, rule, "k")
	}
	first := allow(t, l, rule, "k")
	if first.Allowed || first.RetryAfter <= 400*time.Millisecond || first.RetryAfter > 500*time.Millisecond {
		t.Fatalf("empty bucket: %+v", first)
	}
	time.Sleep(first.RetryAfter + 50*time.Millisecond)
	if d := allow(t, l, rule, "k"); !d.Allowed || d.Remaining != 0 {
		t.Fatalf("after one token's time: %+v", d)
	}
	if d := allow(t, l, rule, "k"); d.Allowed {
		t.Fatalf("only one token should have come back: %+v", d)
	}
	time.Sleep(rule.Window + 100*time.Millisecond)
	for i := range 4 {
		if d := allow(t, l, rule, "k"); !d.Allowed {
			t.Fatalf("after a full window, request %d refused: %+v", i+1, d)
		}
	}
	if d := allow(t, l, rule, "k"); d.Allowed {
		t.Fatalf("the bucket never holds more than its limit: %+v", d)
	}

	// A long idle period does not save up more than the limit.
	small := Rule{Name: "cap", Limit: 2, Window: time.Second}
	allow(t, l, small, "idle")
	// Full after 500 ms; the key expires 1 s after that, so idle in between: only the script's cap holds it at 2
	// (without it, 1 + 2 tokens).
	time.Sleep(time.Second)
	for i := range 2 {
		if d := allow(t, l, small, "idle"); !d.Allowed || d.Remaining != 1-i {
			t.Fatalf("after idling, request %d: %+v", i+1, d)
		}
	}
	if d := allow(t, l, small, "idle"); d.Allowed {
		t.Fatalf("idle time saved up more than the limit: %+v", d)
	}

	// Steady load at twice the rate for 3 s: allowed ≈ burst + rate × elapsed, never more.
	fresh(t)
	start := time.Now()
	allowed := 0
	for time.Since(start) < 3*time.Second {
		if allow(t, l, rule, "steady").Allowed {
			allowed++
		}
		time.Sleep(250 * time.Millisecond)
	}
	elapsed := time.Since(start)
	maxAllowed := rule.Limit + int(elapsed/(500*time.Millisecond))
	if allowed > maxAllowed || allowed < maxAllowed-3 {
		t.Fatalf("allowed %d in %s, want about %d", allowed, elapsed, maxAllowed)
	}
	t.Logf("steady load: %d allowed in %s (limit %d)", allowed, elapsed.Round(time.Millisecond), maxAllowed)
}

// instance is one API process: its own Redis connection pool and HTTP server, sharing only Redis.
func instance(t *testing.T, rule Rule) *httptest.Server {
	t.Helper()
	opts, err := goredis.ParseURL(rdb.URL)
	if err != nil {
		t.Fatal(err)
	}
	client := goredis.NewClient(opts)
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	mw, err := Middleware(NewLimiter(client), rule, quietLog())
	if err != nil {
		t.Fatal(err)
	}
	r := chi.NewRouter()
	r.Use(middleware.ClientIPFromRemoteAddr)
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if u, err := uuid.Parse(req.Header.Get("X-Test-User")); err == nil {
				req = req.WithContext(auth.WithUser(req.Context(), auth.Identity{UserID: u, Role: auth.RoleUser}))
			}
			next.ServeHTTP(w, req)
		})
	})
	r.With(mw).Post("/v1/reservations", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusCreated) })
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv
}

func post(t *testing.T, url string, user uuid.UUID) *http.Response {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, url+"/v1/reservations", nil)
	if err != nil {
		t.Error(err)
		return nil
	}
	req.Header.Set("X-Test-User", user.String())
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Error(err)
		return nil
	}
	return res
}

// RIZ-35 AC1 + AC2 over HTTP: one user alternating between two API instances gets 5 reservations a minute in
// total, then 429 with Retry-After and the RateLimit headers, from either instance.
func TestIntegrationTwoInstancesShareTheLimit(t *testing.T) {
	fresh(t)
	rule := Rule{Name: "reservation", Limit: 5, Window: time.Minute}
	apis := []*httptest.Server{instance(t, rule), instance(t, rule)}
	user := uuid.New()
	for i := range 8 {
		res := post(t, apis[i%2].URL, user)
		if res == nil {
			t.FailNow()
		}
		body, err := io.ReadAll(res.Body)
		if cerr := res.Body.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			t.Fatal(err)
		}
		h := res.Header
		if i < 5 {
			if res.StatusCode != http.StatusCreated || h.Get(HeaderLimit) != "5" || h.Get(HeaderRemaining) != strconv.Itoa(4-i) {
				t.Fatalf("request %d on instance %d: %d %v", i+1, i%2+1, res.StatusCode, h)
			}
			continue
		}
		var env struct {
			Error struct {
				Code    string            `json:"code"`
				Details map[string]string `json:"details"`
			} `json:"error"`
		}
		if err := json.Unmarshal(body, &env); err != nil {
			t.Fatalf("429 body %q: %v", body, err)
		}
		retry, err := strconv.Atoi(h.Get(HeaderRetryAfter))
		if res.StatusCode != http.StatusTooManyRequests || err != nil || retry < 1 || retry > 12 ||
			h.Get(HeaderRemaining) != "0" || h.Get(HeaderReset) == "" || env.Error.Code != "RATE_LIMITED" ||
			env.Error.Details["retry_after_seconds"] != h.Get(HeaderRetryAfter) {
			t.Fatalf("request %d on instance %d: %d %v %s", i+1, i%2+1, res.StatusCode, h, body)
		}
	}

	// Burst of 40 parallel requests from 4 users split over both instances: exactly 5 per user get through.
	fresh(t)
	users := []uuid.UUID{uuid.New(), uuid.New(), uuid.New(), uuid.New()}
	var created [4]atomic.Int32
	var wg sync.WaitGroup
	for i := range 40 {
		wg.Go(func() {
			res := post(t, apis[i%2].URL, users[i%4])
			if res == nil {
				return
			}
			if err := res.Body.Close(); err != nil {
				t.Error(err)
			}
			switch res.StatusCode {
			case http.StatusCreated:
				created[i%4].Add(1)
			case http.StatusTooManyRequests:
			default:
				t.Errorf("unexpected status %d", res.StatusCode)
			}
		})
	}
	wg.Wait()
	for i := range created {
		if n := created[i].Load(); n != 5 {
			t.Errorf("user %d: %d requests allowed across 2 instances, want 5", i, n)
		}
	}
}
