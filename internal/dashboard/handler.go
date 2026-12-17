package dashboard

import (
	"embed"
	"errors"
	"html/template"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// PollInterval is how often the page refreshes the stats (RIZ-36: "polling tiap 2 detik").
const PollInterval = 2 * time.Second

//go:embed web/admin.html web/admin.js web/admin.css web/favicon.svg
var web embed.FS

var page = template.Must(template.ParseFS(web, "web/admin.html"))

// contentSecurityPolicy allows only this origin's script, style and API calls: no inline script, no third-party
// code, no framing. The admin token lives in sessionStorage, so script injection is what must be ruled out.
const contentSecurityPolicy = "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; " +
	"img-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'"

// Handler serves the stats endpoint and the admin page.
type Handler struct {
	svc *Service
	log *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc *Service, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{svc: svc, log: log}
}

// RegisterRoutes mounts GET /v1/admin/events/{id}/stats behind requireAuth and requireAdmin, and the page at
// /admin. The page holds no data: it signs in through /v1/auth/login and reads everything from admin-only
// endpoints, which answer 401/403 to anyone else.
func (h *Handler) RegisterRoutes(r chi.Router, requireAuth, requireAdmin func(http.Handler) http.Handler) {
	r.With(requireAuth, requireAdmin).Get("/v1/admin/events/{id}/stats", h.stats)
	r.Get("/admin", h.page)
	r.Get("/admin/assets/admin.js", h.asset("web/admin.js", "text/javascript; charset=utf-8"))
	r.Get("/admin/assets/admin.css", h.asset("web/admin.css", "text/css; charset=utf-8"))
	r.Get("/admin/assets/favicon.svg", h.asset("web/favicon.svg", "image/svg+xml"))
}

func (h *Handler) stats(w http.ResponseWriter, r *http.Request) {
	eventID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_EVENT_ID", "event id must be a UUID")
		return
	}
	raw, cached, err := h.svc.StatsJSON(r.Context(), eventID)
	if errors.Is(err, ErrEventNotFound) {
		httpx.WriteError(w, h.log, http.StatusNotFound, "NOT_FOUND", "event not found")
		return
	}
	if err != nil {
		h.log.Error("dashboard stats failed", slog.String("event_id", eventID.String()), slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "could not compute stats")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	if cached {
		w.Header().Set("X-Cache", "HIT")
	} else {
		w.Header().Set("X-Cache", "MISS")
	}
	if _, err := w.Write(raw); err != nil {
		h.log.Debug("write stats", slog.String("error", err.Error()))
	}
}

func securityHeaders(w http.ResponseWriter) {
	h := w.Header()
	h.Set("Content-Security-Policy", contentSecurityPolicy)
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Referrer-Policy", "no-referrer")
	h.Set("X-Frame-Options", "DENY")
	h.Set("Cache-Control", "no-store")
}

type pageData struct {
	EventID string
	PollMS  int64
}

func (h *Handler) page(w http.ResponseWriter, r *http.Request) {
	data := pageData{PollMS: PollInterval.Milliseconds()}
	if id, err := uuid.Parse(r.URL.Query().Get("event")); err == nil {
		data.EventID = id.String()
	}
	securityHeaders(w)
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := page.Execute(w, data); err != nil {
		h.log.Error("render admin page", slog.String("error", err.Error()))
	}
}

func (h *Handler) asset(name, contentType string) http.HandlerFunc {
	body, err := web.ReadFile(name)
	if err != nil {
		panic(err) // embedded at build time
	}
	return func(w http.ResponseWriter, _ *http.Request) {
		securityHeaders(w)
		w.Header().Set("Content-Type", contentType)
		if _, err := w.Write(body); err != nil {
			h.log.Debug("write asset", slog.String("error", err.Error()))
		}
	}
}
