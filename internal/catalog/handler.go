package catalog

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// ServiceContract defines the catalog operations consumed by HTTP handlers.
type ServiceContract interface {
	ListEvents(ctx context.Context, cursorToken string, limit int32) (EventListPage, error)
	GetEventDetail(ctx context.Context, eventID uuid.UUID) (EventDetail, error)
	CreateEvent(ctx context.Context, in CreateEventParams) (EventDetail, error)
}

// Handler serves catalog HTTP endpoints.
type Handler struct {
	svc      ServiceContract
	validate *validator.Validate
	log      *slog.Logger
}

// NewHandler creates a catalog HTTP Handler.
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

// RegisterRoutes mounts public and admin catalog routes on r.
// readMiddlewares wrap the public catalog reads (the catalog rate limit, W5-02); adminMiddlewares wrap the admin
// routes.
func (h *Handler) RegisterRoutes(r chi.Router, readMiddlewares []func(http.Handler) http.Handler,
	adminMiddlewares ...func(http.Handler) http.Handler,
) {
	r.With(readMiddlewares...).Get("/v1/events", h.ListEvents)
	r.With(readMiddlewares...).Get("/v1/events/{id}", h.GetEventDetail)

	r.Group(func(admin chi.Router) {
		for _, mw := range adminMiddlewares {
			if mw != nil {
				admin.Use(mw)
			}
		}
		admin.Post("/v1/admin/events", h.CreateEvent)
	})
}

// ListEvents handles GET /v1/events?limit=20&cursor=...
func (h *Handler) ListEvents(w http.ResponseWriter, r *http.Request) {
	var limit int32
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		parsed, err := strconv.ParseInt(rawLimit, 10, 32)
		if err != nil || parsed < 1 || parsed > int64(maxPageLimit) {
			httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_LIMIT",
				fmt.Sprintf("limit must be an integer between 1 and %d", maxPageLimit))
			return
		}
		limit = int32(parsed)
	}

	cursor := r.URL.Query().Get("cursor")
	page, err := h.svc.ListEvents(r.Context(), cursor, limit)
	if err != nil {
		if errors.Is(err, ErrInvalidCursor) {
			httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_CURSOR", "pagination cursor is malformed")
			return
		}
		if errors.Is(err, ErrInvalidInput) {
			httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", err.Error())
			return
		}
		h.log.Error("list events failed", slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to list events")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusOK, page)
}

// GetEventDetail handles GET /v1/events/{id}.
func (h *Handler) GetEventDetail(w http.ResponseWriter, r *http.Request) {
	idStr := chi.URLParam(r, "id")
	eventID, err := uuid.Parse(idStr)
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_EVENT_ID", "event id must be a valid UUID")
		return
	}

	detail, err := h.svc.GetEventDetail(r.Context(), eventID)
	if err != nil {
		if errors.Is(err, ErrNotFound) {
			httpx.WriteError(w, h.log, http.StatusNotFound, "EVENT_NOT_FOUND", "event not found")
			return
		}
		h.log.Error("get event detail failed",
			slog.String("event_id", eventID.String()),
			slog.String("error", err.Error()),
		)
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to fetch event detail")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusOK, detail)
}

type createCategoryRequest struct {
	Name     string `json:"name" validate:"required,min=1,max=100"`
	PriceIDR int64  `json:"price_idr" validate:"gte=0"`
	Quota    int32  `json:"quota" validate:"required,gt=0"`
}

type createEventRequest struct {
	Name         string                  `json:"name" validate:"required,min=3,max=200"`
	Venue        string                  `json:"venue" validate:"required,min=2,max=200"`
	StartsAt     time.Time               `json:"starts_at" validate:"required"`
	SaleStartsAt time.Time               `json:"sale_starts_at" validate:"required"`
	SaleEndsAt   time.Time               `json:"sale_ends_at" validate:"required"`
	Status       string                  `json:"status" validate:"omitempty,oneof=DRAFT PUBLISHED"`
	Categories   []createCategoryRequest `json:"categories" validate:"required,min=1,dive"`
}

// CreateEvent handles POST /v1/admin/events.
func (h *Handler) CreateEvent(w http.ResponseWriter, r *http.Request) {
	var req createEventRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}

	if err := h.validate.Struct(req); err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"request validation failed", formatValidationErrors(err))
		return
	}

	cats := make([]CreateEventCategoryParams, 0, len(req.Categories))
	for _, c := range req.Categories {
		cats = append(cats, CreateEventCategoryParams{
			Name:     c.Name,
			PriceIDR: c.PriceIDR,
			Quota:    c.Quota,
		})
	}

	created, err := h.svc.CreateEvent(r.Context(), CreateEventParams{
		Name:         req.Name,
		Venue:        req.Venue,
		StartsAt:     req.StartsAt,
		SaleStartsAt: req.SaleStartsAt,
		SaleEndsAt:   req.SaleEndsAt,
		Status:       req.Status,
		Categories:   cats,
	})
	if err != nil {
		if errors.Is(err, ErrInvalidInput) {
			httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", err.Error())
			return
		}
		if errors.Is(err, ErrCategoryNameTaken) {
			httpx.WriteError(w, h.log, http.StatusConflict, "DUPLICATE_CATEGORY", err.Error())
			return
		}
		h.log.Error("create event failed", slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to create event")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusCreated, created)
}

func formatValidationErrors(err error) map[string]string {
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
