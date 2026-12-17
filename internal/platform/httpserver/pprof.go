package httpserver

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"time"
)

// PprofHandler serves the net/http/pprof endpoints under /debug/pprof/ on its own mux. It is never mounted on the
// API router: profiles expose internals, so they live on a separate, loopback-only listener (PPROF_ADDR, W5-05).
func PprofHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", pprof.Index) // also serves heap, goroutine, allocs, block, mutex, ...
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	return mux
}

// RunPprof serves PprofHandler on addr until ctx is canceled. With an empty addr it does nothing. A failure is
// logged, never fatal: profiling must not take the service down.
func RunPprof(ctx context.Context, addr string, log *slog.Logger) {
	if addr == "" {
		return
	}
	// No write timeout: a CPU profile streams for ?seconds= (30 s by default).
	srv := &http.Server{Addr: addr, Handler: PprofHandler(), ReadHeaderTimeout: readHeaderTimeout}
	if err := Run(ctx, srv, log.With(slog.String("server", "pprof")), 5*time.Second); err != nil {
		log.Error("pprof server stopped", slog.String("error", err.Error()))
	}
}
