package main

import (
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
)

func TestProbeReportsHealthAndFailure(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(healthy.Close)
	t.Setenv("PAYSIM_PORT", portOf(t, healthy.URL))
	if err := probe(); err != nil {
		t.Fatalf("healthy simulator: %v", err)
	}

	unhealthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	t.Cleanup(unhealthy.Close)
	t.Setenv("PAYSIM_PORT", portOf(t, unhealthy.URL))
	if err := probe(); err == nil {
		t.Fatal("503 must fail the health check")
	}

	for _, bad := range []string{"0", "70000", "abc"} {
		t.Setenv("PAYSIM_PORT", bad)
		if err := probe(); err == nil {
			t.Fatalf("PAYSIM_PORT=%q accepted", bad)
		}
	}
}

func portOf(t *testing.T, rawURL string) string {
	t.Helper()
	_, port, err := net.SplitHostPort(rawURL[len("http://"):])
	if err != nil {
		t.Fatal(err)
	}
	if _, err := strconv.Atoi(port); err != nil {
		t.Fatal(err)
	}
	return port
}
