package reservation

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// ServiceContract defines the reservation operations consumed by HTTP handlers.
type ServiceContract interface {
	Reserve(ctx context.Context, userID, categoryID uuid.UUID, qty int32) (Detail, error)
	GetByID(ctx context.Context, userID, reservationID uuid.UUID) (Detail, error)
	Cancel(ctx context.Context, userID, reservationID uuid.UUID) (Detail, error)
}

// Handler serves authenticated reservation HTTP endpoints.
type Handler struct {
	svc      ServiceContract
	validate *validator.Validate
	log      *slog.Logger
}

// NewHandler constructs a reservation HTTP Handler.
func NewHandler(svc ServiceContract, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.Default()
	}
	return &Handler{
		svc:      svc,
		validate: validator.New(validator.WithRequiredStructEnabled()),
		log:      log,
	}
}

// RegisterRoutes mounts authenticated reservation routes on r protected by authMiddleware. createMiddlewares
// wrap only POST /v1/reservations, in order (rate limit, waiting room admission).
func (h *Handler) RegisterRoutes(r chi.Router, authMiddleware func(http.Handler) http.Handler,
	createMiddlewares ...func(http.Handler) http.Handler,
) {
	r.Group(func(pr chi.Router) {
		if authMiddleware != nil {
			pr.Use(authMiddleware)
		}
		pr.With(createMiddlewares...).Post("/v1/reservations", h.Create)
		pr.Get("/v1/reservations/{id}", h.GetByID)
		pr.Delete("/v1/reservations/{id}", h.Cancel)
	})
}

type createReservationRequest struct {
	CategoryID string `json:"category_id" validate:"required,uuid4|uuid"`
	Qty        int32  `json:"qty" validate:"required,min=1,max=4"`
}

// Create handles POST /v1/reservations.
func (h *Handler) Create(w http.ResponseWriter, r *http.Request) {
	identity, ok := auth.UserFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	var req createReservationRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}

	if err := h.validate.Struct(req); err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"request validation failed", formatReservationValidationErrors(err))
		return
	}

	categoryID, err := uuid.Parse(req.CategoryID)
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "invalid category_id")
		return
	}

	detail, err := h.svc.Reserve(r.Context(), identity.UserID, categoryID, req.Qty)
	if err != nil {
		h.writeDomainError(w, err, "create reservation failed")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusCreated, detail)
}

// GetByID handles GET /v1/reservations/{id}.
func (h *Handler) GetByID(w http.ResponseWriter, r *http.Request) {
	identity, ok := auth.UserFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	resvID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_RESERVATION_ID", "reservation id must be a valid UUID")
		return
	}

	detail, err := h.svc.GetByID(r.Context(), identity.UserID, resvID)
	if err != nil {
		h.writeDomainError(w, err, "get reservation failed")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusOK, detail)
}

// Cancel handles DELETE /v1/reservations/{id}.
func (h *Handler) Cancel(w http.ResponseWriter, r *http.Request) {
	identity, ok := auth.UserFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "UNAUTHORIZED", "authentication required")
		return
	}

	resvID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_RESERVATION_ID", "reservation id must be a valid UUID")
		return
	}

	detail, err := h.svc.Cancel(r.Context(), identity.UserID, resvID)
	if err != nil {
		h.writeDomainError(w, err, "cancel reservation failed")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusOK, detail)
}

func (h *Handler) writeDomainError(w http.ResponseWriter, err error, logMsg string) {
	switch {
	case errors.Is(err, ErrInvalidQty):
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "INVALID_QUANTITY", err.Error())
	case errors.Is(err, ErrNotFound):
		httpx.WriteError(w, h.log, http.StatusNotFound, "NOT_FOUND", "resource not found")
	case errors.Is(err, ErrForbidden):
		httpx.WriteError(w, h.log, http.StatusForbidden, "FORBIDDEN", "access to this reservation is forbidden")
	case errors.Is(err, ErrSoldOut):
		httpx.WriteError(w, h.log, http.StatusConflict, "SOLD_OUT", "tickets for this category are sold out")
	case errors.Is(err, ErrAlreadyHeld):
		httpx.WriteError(w, h.log, http.StatusConflict, "ALREADY_RESERVED", "you already have an active reservation for this event")
	case errors.Is(err, ErrReservationInProgress):
		httpx.WriteError(w, h.log, http.StatusConflict, "RESERVATION_IN_PROGRESS", "reservation is currently being processed")
	case errors.Is(err, ErrEventNotOnSale):
		httpx.WriteError(w, h.log, http.StatusConflict, "EVENT_NOT_ON_SALE", "event is not currently on sale")
	case errors.Is(err, ErrQueueTokenRejected):
		httpx.WriteError(w, h.log, http.StatusForbidden, "QUEUE_TOKEN_INVALID", "admission token is not for this event")
	case errors.Is(err, ErrInvalidTransition):
		httpx.WriteError(w, h.log, http.StatusConflict, "INVALID_STATE", "reservation can no longer be modified")
	default:
		h.log.Error(logMsg, slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal server error")
	}
}

func formatReservationValidationErrors(err error) map[string]string {
	var ve validator.ValidationErrors
	if !errors.As(err, &ve) {
		return nil
	}
	details := make(map[string]string, len(ve))
	for _, fe := range ve {
		field := strings.ToLower(fe.Field())
		details[field] = fmt.Sprintf("failed %s validation", fe.Tag())
	}
	return details
}
