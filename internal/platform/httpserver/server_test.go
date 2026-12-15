package httpserver

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
)

func testConfig(appEnv string) config.Config {
	return config.Config{
		AppEnv:          appEnv,
		HTTPPort:        8080,
		ShutdownTimeout: 15 * time.Second,
		LogLevel:        "info",
		LogFormat:       "json",
	}
}

func TestRequestIDAndAccessLog(t *testing.T) {
	t.Run("generates request_id and logs json access entry", func(t *testing.T) {
		var buf bytes.Buffer
		log := logger.NewWithWriter(&buf, "warticket-api", "prod", "info", "json")
		router := NewRouter(testConfig("prod"), log, nil)

		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusOK {
			t.Fatalf("expected 200, got %d", rec.Code)
		}

		reqID := rec.Header().Get("X-Request-ID")
		if reqID == "" {
			t.Fatal("expected non-empty X-Request-ID response header")
		}

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("expected valid json access log: %v (raw: %s)", err, buf.String())
		}
		if entry["request_id"] != reqID {
			t.Errorf("expected log request_id %q, got %v", reqID, entry["request_id"])
		}
		if entry["method"] != http.MethodGet || entry["path"] != "/healthz" {
			t.Errorf("unexpected method/path in log: %v %v", entry["method"], entry["path"])
		}
	})

	t.Run("preserves incoming X-Request-ID header", func(t *testing.T) {
		var buf bytes.Buffer
		log := logger.NewWithWriter(&buf, "warticket-api", "prod", "info", "json")
		router := NewRouter(testConfig("prod"), log, nil)

		req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
		req.Header.Set("X-Request-ID", "trace-abc-123")
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if got := rec.Header().Get("X-Request-ID"); got != "trace-abc-123" {
			t.Fatalf("expected X-Request-ID trace-abc-123, got %q", got)
		}
	})
}

func TestRecovererMiddleware(t *testing.T) {
	var buf bytes.Buffer
	log := logger.NewWithWriter(&buf, "warticket-api", "prod", "info", "json")

	baseRouter := NewRouter(testConfig("prod"), log, nil)
	r, ok := baseRouter.(chi.Router)
	if !ok {
		t.Fatal("expected chi.Router")
	}
	r.Get("/panic", func(http.ResponseWriter, *http.Request) {
		panic("boom")
	})

	req := httptest.NewRequest(http.MethodGet, "/panic", nil)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("expected 500 on panic, got %d", rec.Code)
	}
	if rec.Header().Get("X-Request-ID") == "" {
		t.Error("expected X-Request-ID header on recovered panic")
	}

	// Ensure server remains healthy on subsequent requests.
	req2 := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec2 := httptest.NewRecorder()
	r.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200 after panic recovery, got %d", rec2.Code)
	}
}

func TestReadinessAndDevSlowRoute(t *testing.T) {
	t.Run("readyz returns 503 when checker fails", func(t *testing.T) {
		var buf bytes.Buffer
		log := logger.NewWithWriter(&buf, "warticket-api", "prod", "info", "json")
		router := NewRouter(testConfig("prod"), log, func(context.Context) error {
			return errors.New("redis down")
		})

		req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusServiceUnavailable {
			t.Fatalf("expected 503, got %d", rec.Code)
		}
	})

	t.Run("debug slow route is absent outside dev", func(t *testing.T) {
		var buf bytes.Buffer
		log := logger.NewWithWriter(&buf, "warticket-api", "prod", "info", "json")
		router := NewRouter(testConfig("prod"), log, nil)

		req := httptest.NewRequest(http.MethodGet, "/debug/slow", nil)
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)

		if rec.Code != http.StatusNotFound {
			t.Fatalf("expected 404 for /debug/slow in prod, got %d", rec.Code)
		}
	})

	t.Run("debug slow route is registered in dev", func(t *testing.T) {
		var buf bytes.Buffer
		log := logger.NewWithWriter(&buf, "warticket-api", "dev", "info", "json")
		router := NewRouter(testConfig("dev"), log, nil)

		// Verify route registration without waiting 5s in unit test.
		r, ok := router.(chi.Router)
		if !ok {
			t.Fatal("expected chi.Router")
		}
		if !r.Match(chi.NewRouteContext(), http.MethodGet, "/debug/slow") {
			t.Fatal("expected /debug/slow route to be registered when APP_ENV=dev")
		}
	})
}

func TestGracefulShutdownDrainsInFlightRequest(t *testing.T) {
	var (
		mu  sync.Mutex
		buf bytes.Buffer
	)
	log := logger.NewWithWriter(&syncWriter{mu: &mu, buf: &buf}, "warticket-api", "prod", "info", "json")

	started := make(chan struct{})
	release := make(chan struct{})

	r := chi.NewRouter()
	r.Get("/slow", func(w http.ResponseWriter, _ *http.Request) {
		close(started)
		<-release
		writeJSON(w, log, http.StatusOK, map[string]string{"status": "completed"})
	})

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := NewServer(ln.Addr().String(), r)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	runDone := make(chan error, 1)
	go func() {
		runDone <- RunListener(ctx, srv, ln, log, 5*time.Second)
	}()

	reqErrCh := make(chan error, 1)
	statusCh := make(chan int, 1)
	go func() {
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + ln.Addr().String() + "/slow")
		if err != nil {
			reqErrCh <- err
			return
		}
		statusCh <- resp.StatusCode
		reqErrCh <- resp.Body.Close()
	}()

	<-started
	cancel()
	// Give Shutdown a brief moment to enter draining state before releasing the handler.
	time.Sleep(50 * time.Millisecond)
	close(release)

	if err := <-reqErrCh; err != nil {
		t.Fatalf("in-flight request failed during graceful shutdown: %v", err)
	}
	if code := <-statusCh; code != http.StatusOK {
		t.Fatalf("expected 200 for in-flight request, got %d", code)
	}
	if err := <-runDone; err != nil {
		t.Fatalf("RunListener returned error: %v", err)
	}

	mu.Lock()
	logs := buf.String()
	mu.Unlock()
	if !strings.Contains(logs, "http server stopped gracefully") {
		t.Fatalf("expected graceful stop log, got: %s", logs)
	}
}

type syncWriter struct {
	mu  *sync.Mutex
	buf *bytes.Buffer
}

func (w *syncWriter) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.buf.Write(p)
}
