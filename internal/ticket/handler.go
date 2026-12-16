package ticket

import (
	"context"
	"encoding/base64"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// Lister is what the handler needs.
type Lister interface {
	OrderTickets(ctx context.Context, userID, orderID uuid.UUID) (OrderTickets, error)
}

// Handler serves GET /v1/orders/{id}/tickets.
type Handler struct {
	svc Lister
	log *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc Lister, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{svc: svc, log: log}
}

// RegisterRoutes mounts GET /v1/orders/{id}/tickets behind authMiddleware.
func (h *Handler) RegisterRoutes(r chi.Router, authMiddleware func(http.Handler) http.Handler) {
	r.Group(func(pr chi.Router) {
		if authMiddleware != nil {
			pr.Use(authMiddleware)
		}
		pr.Get("/v1/orders/{id}/tickets", h.List)
	})
}

type ticketsResponse struct {
	OrderID     uuid.UUID        `json:"order_id"`
	OrderStatus string           `json:"order_status"`
	ConfirmedAt *time.Time       `json:"confirmed_at"`
	EmailSentAt *time.Time       `json:"email_sent_at"`
	Tickets     []ticketResponse `json:"tickets"`
}

type ticketResponse struct {
	ID           uuid.UUID `json:"id"`
	Seq          int32     `json:"seq"`
	Code         string    `json:"code"`
	EventID      uuid.UUID `json:"event_id"`
	EventName    string    `json:"event_name"`
	CategoryID   uuid.UUID `json:"category_id"`
	CategoryName string    `json:"category_name"`
	IssuedAt     time.Time `json:"issued_at"`
	QRPNGBase64  string    `json:"qr_png_base64"`
}

// List handles GET /v1/orders/{id}/tickets: the caller's own order only; 404 otherwise.
func (h *Handler) List(w http.ResponseWriter, r *http.Request) {
	identity, ok := auth.UserFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}
	orderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_ORDER_ID", "order id must be a valid UUID")
		return
	}
	res, err := h.svc.OrderTickets(r.Context(), identity.UserID, orderID)
	if errors.Is(err, ErrOrderNotFound) {
		httpx.WriteError(w, h.log, http.StatusNotFound, "ORDER_NOT_FOUND", "order not found")
		return
	}
	if err != nil {
		h.log.Error("list order tickets failed", slog.String("order_id", orderID.String()), slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
		return
	}
	out := ticketsResponse{
		OrderID: res.OrderID, OrderStatus: res.OrderStatus, ConfirmedAt: res.ConfirmedAt, EmailSentAt: res.EmailSentAt,
		Tickets: make([]ticketResponse, 0, len(res.Tickets)),
	}
	for _, t := range res.Tickets {
		out.Tickets = append(out.Tickets, ticketResponse{
			ID: t.ID, Seq: t.Seq, Code: t.Code, EventID: t.EventID, EventName: t.EventName, CategoryID: t.CategoryID,
			CategoryName: t.CategoryName, IssuedAt: t.IssuedAt, QRPNGBase64: base64.StdEncoding.EncodeToString(t.QRPNG),
		})
	}
	httpx.WriteJSON(w, h.log, http.StatusOK, out)
}
