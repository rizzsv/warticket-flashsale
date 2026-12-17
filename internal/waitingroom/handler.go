package waitingroom

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"strconv"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// Handler serves the waiting room endpoints.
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

// RegisterRoutes mounts join and status for authenticated users, and the queue settings for admins.
// limiters wrap join (W5-02 rate limit), in order.
func (h *Handler) RegisterRoutes(r chi.Router, requireAuth, requireAdmin func(http.Handler) http.Handler,
	joinMiddlewares ...func(http.Handler) http.Handler,
) {
	r.Group(func(pr chi.Router) {
		pr.Use(requireAuth)
		pr.With(joinMiddlewares...).Post("/v1/events/{id}/queue/join", h.join)
		pr.Get("/v1/events/{id}/queue/status", h.status)
		pr.Group(func(ar chi.Router) {
			ar.Use(requireAdmin)
			ar.Get("/v1/admin/events/{id}/queue", h.info)
			ar.Put("/v1/admin/events/{id}/queue/admit-rate", h.setRate)
		})
	})
}

func (h *Handler) join(w http.ResponseWriter, r *http.Request) {
	h.serveView(w, r, h.svc.Join)
}

func (h *Handler) status(w http.ResponseWriter, r *http.Request) {
	h.serveView(w, r, h.svc.Status)
}

func (h *Handler) serveView(w http.ResponseWriter, r *http.Request, f func(context.Context, uuid.UUID, uuid.UUID) (View, error)) {
	identity, ok := auth.UserFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}
	eventID, ok := h.eventID(w, r)
	if !ok {
		return
	}
	v, err := f(r.Context(), eventID, identity.UserID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	if v.RetryAfterSeconds > 0 {
		w.Header().Set("Retry-After", strconv.Itoa(v.RetryAfterSeconds))
	}
	w.Header().Set("Cache-Control", "no-store") // the answer carries a personal token
	httpx.WriteJSON(w, h.log, http.StatusOK, v)
}

func (h *Handler) info(w http.ResponseWriter, r *http.Request) {
	eventID, ok := h.eventID(w, r)
	if !ok {
		return
	}
	info, err := h.svc.Info(r.Context(), eventID)
	if err != nil {
		h.writeError(w, err)
		return
	}
	httpx.WriteJSON(w, h.log, http.StatusOK, info)
}

type setRateRequest struct {
	AdmitRate int `json:"admit_rate"`
}

func (h *Handler) setRate(w http.ResponseWriter, r *http.Request) {
	eventID, ok := h.eventID(w, r)
	if !ok {
		return
	}
	var req setRateRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	info, err := h.svc.SetAdmitRate(r.Context(), eventID, req.AdmitRate)
	if err != nil {
		h.writeError(w, err)
		return
	}
	identity, _ := auth.UserFromContext(r.Context())
	h.log.Warn("waiting room admit rate changed", slog.String("event_id", eventID.String()),
		slog.Int("admit_rate", req.AdmitRate), slog.String("admin_id", identity.UserID.String()))
	httpx.WriteJSON(w, h.log, http.StatusOK, info)
}

func (h *Handler) eventID(w http.ResponseWriter, r *http.Request) (uuid.UUID, bool) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_EVENT_ID", "event id must be a valid UUID")
		return uuid.Nil, false
	}
	return id, true
}

func (h *Handler) writeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, ErrEventNotFound):
		httpx.WriteError(w, h.log, http.StatusNotFound, "NOT_FOUND", "event not found")
	case errors.Is(err, ErrEventNotOnSale):
		httpx.WriteError(w, h.log, http.StatusConflict, "EVENT_NOT_ON_SALE", "event is not on sale")
	case errors.Is(err, ErrNotInQueue):
		httpx.WriteError(w, h.log, http.StatusNotFound, "NOT_IN_QUEUE", "you are not in this event's waiting room; join it first")
	case errors.Is(err, ErrInvalidRate):
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "admit_rate must be between 1 and 100000")
	default:
		h.log.Error("waiting room request failed", slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}
