package order

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
)

// paymentRetryAfterSeconds is the Retry-After hint sent when the gateway is unavailable.
const paymentRetryAfterSeconds = "2"

// Checkouter is the checkout operation consumed by the HTTP handler.
type Checkouter interface {
	Checkout(ctx context.Context, userID, reservationID uuid.UUID, checkoutKey string) (CheckoutResult, error)
}

// Handler serves the authenticated checkout endpoint.
type Handler struct {
	svc      Checkouter
	validate *validator.Validate
	log      *slog.Logger
}

// NewHandler constructs an order HTTP Handler.
func NewHandler(svc Checkouter, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{
		svc:      svc,
		validate: validator.New(validator.WithRequiredStructEnabled()),
		log:      log,
	}
}

// RegisterRoutes mounts POST /v1/checkout. authMiddleware must run before idempotencyMiddleware,
// because idempotency keys are scoped to the authenticated user.
func (h *Handler) RegisterRoutes(r chi.Router, authMiddleware, idempotencyMiddleware func(http.Handler) http.Handler) {
	r.Group(func(pr chi.Router) {
		if authMiddleware != nil {
			pr.Use(authMiddleware)
		}
		if idempotencyMiddleware != nil {
			pr.Use(idempotencyMiddleware)
		}
		pr.Post("/v1/checkout", h.Checkout)
	})
}

type checkoutRequest struct {
	ReservationID string `json:"reservation_id" validate:"required,uuid"`
}

// Checkout handles POST /v1/checkout.
func (h *Handler) Checkout(w http.ResponseWriter, r *http.Request) {
	identity, ok := auth.UserFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	var req checkoutRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if err := h.validate.Struct(req); err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "request validation failed",
			map[string]string{"reservation_id": "must be a valid UUID"})
		return
	}
	reservationID, err := uuid.Parse(req.ReservationID)
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "invalid reservation_id")
		return
	}

	// The idempotency middleware already enforced a UUID key; normalise it the same way it does.
	checkoutKey := ""
	if key, parseErr := uuid.Parse(r.Header.Get(idempotency.HeaderKey)); parseErr == nil {
		checkoutKey = key.String()
	}

	result, err := h.svc.Checkout(r.Context(), identity.UserID, reservationID, checkoutKey)
	if err != nil {
		h.writeCheckoutError(w, err)
		return
	}
	httpx.WriteJSON(w, h.log, http.StatusCreated, result)
}

func (h *Handler) writeCheckoutError(w http.ResponseWriter, err error) {
	var payErr *PaymentUnavailableError
	switch {
	case errors.Is(err, ErrReservationNotFound):
		httpx.WriteError(w, h.log, http.StatusNotFound, "NOT_FOUND", "reservation not found")
	case errors.Is(err, ErrReservationExpired):
		httpx.WriteError(w, h.log, http.StatusGone, "RESERVATION_EXPIRED", "reservation has expired")
	case errors.Is(err, ErrAlreadyCheckedOut):
		httpx.WriteError(w, h.log, http.StatusConflict, "ORDER_ALREADY_EXISTS", "an order already exists for this reservation")
	case errors.Is(err, ErrReservationNotActive):
		httpx.WriteError(w, h.log, http.StatusConflict, "RESERVATION_NOT_ACTIVE", "reservation can no longer be checked out")
	case errors.Is(err, ErrOrderNotPayable):
		httpx.WriteError(w, h.log, http.StatusConflict, "ORDER_NOT_PAYABLE", "order is no longer awaiting payment")
	case errors.As(err, &payErr):
		// 5xx: the idempotency middleware releases the key, so the client can retry with the same key
		// and resume this order instead of being told it already exists.
		w.Header().Set("Retry-After", paymentRetryAfterSeconds)
		httpx.WriteError(w, h.log, http.StatusBadGateway, "PAYMENT_GATEWAY_UNAVAILABLE",
			"order created but the payment gateway is unavailable; retry with the same Idempotency-Key",
			map[string]string{"order_id": payErr.OrderID.String()})
	default:
		h.log.Error("checkout failed", slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}
