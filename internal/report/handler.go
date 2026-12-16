package report

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// Summarizer is what the handler needs.
type Summarizer interface {
	EventSummary(ctx context.Context, eventID uuid.UUID) (EventSummary, error)
}

// Handler serves GET /v1/admin/events/{id}/summary.
type Handler struct {
	svc Summarizer
	log *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc Summarizer, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{svc: svc, log: log}
}

// RegisterRoutes mounts the admin summary behind authMiddleware and adminMiddleware.
func (h *Handler) RegisterRoutes(r chi.Router, authMiddleware, adminMiddleware func(http.Handler) http.Handler) {
	r.Group(func(pr chi.Router) {
		if authMiddleware != nil {
			pr.Use(authMiddleware)
		}
		if adminMiddleware != nil {
			pr.Use(adminMiddleware)
		}
		pr.Get("/v1/admin/events/{id}/summary", h.Get)
	})
}

type summaryResponse struct {
	EventID     uuid.UUID          `json:"event_id"`
	EventName   string             `json:"event_name"`
	TicketsSold int64              `json:"tickets_sold"`
	RevenueIDR  int64              `json:"revenue_idr"`
	Categories  []categoryResponse `json:"categories"`
}

type categoryResponse struct {
	CategoryID   uuid.UUID  `json:"category_id"`
	CategoryName string     `json:"category_name"`
	TicketsSold  int64      `json:"tickets_sold"`
	RevenueIDR   int64      `json:"revenue_idr"`
	OrdersCount  int64      `json:"orders_count"`
	UpdatedAt    *time.Time `json:"updated_at"`
}

// Get handles GET /v1/admin/events/{id}/summary.
func (h *Handler) Get(w http.ResponseWriter, r *http.Request) {
	eventID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_EVENT_ID", "event id must be a valid UUID")
		return
	}
	s, err := h.svc.EventSummary(r.Context(), eventID)
	if errors.Is(err, ErrEventNotFound) {
		httpx.WriteError(w, h.log, http.StatusNotFound, "EVENT_NOT_FOUND", "event not found")
		return
	}
	if err != nil {
		h.log.Error("event summary failed", slog.String("event_id", eventID.String()), slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
		return
	}
	out := summaryResponse{EventID: s.EventID, EventName: s.EventName, TicketsSold: s.TicketsSold, RevenueIDR: s.RevenueIDR,
		Categories: make([]categoryResponse, 0, len(s.Categories))}
	for _, c := range s.Categories {
		out.Categories = append(out.Categories, categoryResponse{CategoryID: c.CategoryID, CategoryName: c.CategoryName,
			TicketsSold: c.TicketsSold, RevenueIDR: c.RevenueIDR, OrdersCount: c.OrdersCount, UpdatedAt: c.UpdatedAt})
	}
	httpx.WriteJSON(w, h.log, http.StatusOK, out)
}
