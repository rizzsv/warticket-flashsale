// Package httpserver wires the chi HTTP router, middlewares, health endpoints, and graceful shutdown.
package httpserver

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"runtime/debug"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"

	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
)

const (
	readHeaderTimeout = 5 * time.Second
	devSlowDelay      = 5 * time.Second
)

// ReadinessChecker verifies that critical downstream dependencies are reachable.
type ReadinessChecker func(ctx context.Context) error

// NewRouter constructs the application HTTP router with request ID, access logging, panic recovery,
// health routes, and optional domain route registrars.
func NewRouter(cfg config.Config, log *slog.Logger, readiness ReadinessChecker, registrars ...func(chi.Router)) http.Handler {
	r := chi.NewRouter()

	r.Use(middleware.RequestID)
	// The client IP (access log, per-IP rate limits) is the TCP peer, unless the peer is one of the configured
	// reverse proxies: only then is X-Forwarded-For read, right to left, skipping trusted hops (W5-02).
	if len(cfg.TrustedProxies) > 0 {
		r.Use(middleware.ClientIPFromXFF(cfg.TrustedProxies...))
	} else {
		r.Use(middleware.ClientIPFromRemoteAddr)
	}
	r.Use(accessLogMiddleware(log))
	r.Use(recovererMiddleware(log))

	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, log, http.StatusOK, map[string]string{"status": "ok"})
	})

	r.Get("/readyz", func(w http.ResponseWriter, req *http.Request) {
		if readiness != nil {
			if err := readiness(req.Context()); err != nil {
				log.Warn("readiness check failed",
					slog.String("request_id", middleware.GetReqID(req.Context())),
					slog.String("error", err.Error()),
				)
				writeJSON(w, log, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
				return
			}
		}
		writeJSON(w, log, http.StatusOK, map[string]string{"status": "ready"})
	})

	if cfg.IsDev() {
		r.Get("/debug/slow", func(w http.ResponseWriter, _ *http.Request) {
			time.Sleep(devSlowDelay)
			writeJSON(w, log, http.StatusOK, map[string]string{"status": "completed"})
		})
	}

	for _, register := range registrars {
		if register != nil {
			register(r)
		}
	}

	return r
}

// NewServer constructs an *http.Server with safe timeouts for the given handler.
func NewServer(addr string, handler http.Handler) *http.Server {
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: readHeaderTimeout,
	}
}

// Run starts srv and blocks until ctx is canceled (or the server exits unexpectedly),
// then performs a graceful shutdown bounded by shutdownTimeout.
func Run(ctx context.Context, srv *http.Server, log *slog.Logger, shutdownTimeout time.Duration) error {
	ln, err := net.Listen("tcp", srv.Addr)
	if err != nil {
		return err
	}
	return RunListener(ctx, srv, ln, log, shutdownTimeout)
}

// RunListener serves srv on ln until ctx is canceled and shuts down gracefully within shutdownTimeout.
func RunListener(ctx context.Context, srv *http.Server, ln net.Listener, log *slog.Logger, shutdownTimeout time.Duration) error {
	errCh := make(chan error, 1)

	go func() {
		log.Info("http server listening", slog.String("addr", ln.Addr().String()))
		if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
		log.Info("shutdown signal received, draining active requests",
			slog.Duration("timeout", shutdownTimeout),
		)

		shutdownCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
		defer cancel()

		if err := srv.Shutdown(shutdownCtx); err != nil {
			return err
		}

		// Wait for ListenAndServe goroutine to finish returning after Shutdown.
		if err := <-errCh; err != nil {
			return err
		}

		log.Info("http server stopped gracefully")
		return nil
	}
}

func accessLogMiddleware(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reqID := middleware.GetReqID(r.Context())
			if reqID != "" {
				w.Header().Set("X-Request-ID", reqID)
			}

			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			start := time.Now()

			next.ServeHTTP(ww, r)

			log.Info("http request",
				slog.String("request_id", reqID),
				slog.String("method", r.Method),
				slog.String("path", r.URL.Path),
				slog.Int("status", ww.Status()),
				slog.Int("bytes", ww.BytesWritten()),
				slog.Int64("duration_ms", time.Since(start).Milliseconds()),
				slog.String("remote_ip", middleware.GetClientIP(r.Context())),
			)
		})
	}
}

func recovererMiddleware(log *slog.Logger) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			defer func(ctx context.Context) {
				rec := recover()
				if rec == nil {
					return
				}
				if rec == http.ErrAbortHandler {
					panic(rec)
				}

				log.Error("panic recovered",
					slog.String("request_id", middleware.GetReqID(ctx)),
					slog.String("method", r.Method),
					slog.String("path", r.URL.Path),
					slog.Any("panic", rec),
					slog.String("stack", string(debug.Stack())),
				)

				if r.Header.Get("Connection") != "Upgrade" {
					writeJSON(w, log, http.StatusInternalServerError, map[string]string{"error": "internal server error"})
				}
			}(r.Context())

			next.ServeHTTP(w, r)
		})
	}
}

func writeJSON(w http.ResponseWriter, log *slog.Logger, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		log.Error("encode json response", slog.String("error", err.Error()))
	}
}
