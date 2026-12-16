package reconcile

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// Reconciler is the use case behind the admin endpoint.
type Reconciler interface {
	Reconcile(ctx context.Context, categoryID uuid.UUID, mode Mode, source Source) (Result, error)
}

// Handler serves POST /v1/admin/categories/{id}/reconcile.
type Handler struct {
	svc Reconciler
	log *slog.Logger
}

// NewHandler returns a Handler.
func NewHandler(svc Reconciler, log *slog.Logger) *Handler {
	return &Handler{svc: svc, log: log}
}

// RegisterRoutes mounts the admin endpoint behind adminMiddlewares (authentication + admin role).
func (h *Handler) RegisterRoutes(r chi.Router, adminMiddlewares ...func(http.Handler) http.Handler) {
	r.Group(func(admin chi.Router) {
		for _, mw := range adminMiddlewares {
			if mw != nil {
				admin.Use(mw)
			}
		}
		admin.Post("/v1/admin/categories/{id}/reconcile", h.reconcile)
	})
}

func (h *Handler) reconcile(w http.ResponseWriter, r *http.Request) {
	categoryID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_CATEGORY_ID", "category id must be a UUID")
		return
	}
	mode := ModeReport
	switch r.URL.Query().Get("fix") {
	case "", "false":
	case "true":
		mode = ModeFix
	default:
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_FIX", "fix must be true or false")
		return
	}

	res, err := h.svc.Reconcile(r.Context(), categoryID, mode, SourceAdmin)
	switch {
	case errors.Is(err, ErrCategoryNotFound):
		httpx.WriteError(w, h.log, http.StatusNotFound, "CATEGORY_NOT_FOUND", "ticket category not found")
	case errors.Is(err, ErrInProgress):
		httpx.WriteError(w, h.log, http.StatusConflict, "RECONCILE_IN_PROGRESS", "reconciliation of this category is already running")
	case err != nil:
		h.log.Error("admin stock reconciliation failed", slog.String("category_id", categoryID.String()), slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
	default:
		httpx.WriteJSON(w, h.log, http.StatusOK, res)
	}
}
