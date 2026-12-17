package httpserver

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rizzsv/warticket-flashsale/internal/platform/logger"
)

func TestPprofOnlyOnItsOwnHandler(t *testing.T) {
	log := logger.NewWithWriter(io.Discard, "warticket-api", "prod", "info", "json")
	for _, path := range []string{"/debug/pprof/", "/debug/pprof/cmdline", "/debug/pprof/heap", "/debug/pprof/goroutine?debug=1"} {
		rec := httptest.NewRecorder()
		PprofHandler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != http.StatusOK {
			t.Errorf("pprof handler %s = %d", path, rec.Code)
		}
		// The API router must not know these paths, in dev or prod.
		for _, env := range []string{"dev", "prod"} {
			rec = httptest.NewRecorder()
			NewRouter(testConfig(env), log, nil).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
			if rec.Code != http.StatusNotFound {
				t.Errorf("API router (%s) %s = %d, want 404", env, path, rec.Code)
			}
		}
	}
}

func TestRunPprofServesOnAddrAndStops(t *testing.T) {
	log := logger.NewWithWriter(io.Discard, "warticket-api", "prod", "info", "json")
	RunPprof(context.Background(), "", log) // empty address: returns at once, nothing listens

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		RunPprof(ctx, addr, log)
	}()
	var body string
	deadline := time.Now().Add(5 * time.Second)
	for {
		res, err := http.Get("http://" + addr + "/debug/pprof/cmdline")
		if err == nil {
			raw, readErr := io.ReadAll(res.Body)
			if closeErr := res.Body.Close(); readErr == nil {
				readErr = closeErr
			}
			if readErr != nil {
				t.Fatal(readErr)
			}
			body = string(raw)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("pprof server never answered: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	if !strings.Contains(body, "httpserver") {
		t.Errorf("cmdline = %q, want the test binary", body)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("RunPprof did not stop after cancel")
	}
}
