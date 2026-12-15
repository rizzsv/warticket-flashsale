package auth

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"

	"github.com/go-chi/chi/v5"
	"github.com/go-playground/validator/v10"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

// ServiceContract defines the auth operations consumed by HTTP handlers.
type ServiceContract interface {
	Register(ctx context.Context, email, password string) (PublicUser, error)
	Login(ctx context.Context, email, password string) (LoginResult, error)
}

// Handler serves authentication HTTP endpoints.
type Handler struct {
	svc      ServiceContract
	validate *validator.Validate
	log      *slog.Logger
}

// NewHandler creates an auth HTTP Handler.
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

// RegisterRoutes mounts public authentication routes on r.
func (h *Handler) RegisterRoutes(r chi.Router) {
	r.Post("/v1/auth/register", h.Register)
	r.Post("/v1/auth/login", h.Login)
}

type registerRequest struct {
	Email    string `json:"email" validate:"required,email,max=254"`
	Password string `json:"password" validate:"required,min=8,max=72"`
}

type loginRequest struct {
	Email    string `json:"email" validate:"required,email,max=254"`
	Password string `json:"password" validate:"required,min=1,max=72"`
}

// Register handles POST /v1/auth/register.
func (h *Handler) Register(w http.ResponseWriter, r *http.Request) {
	var req registerRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}

	if err := h.validate.Struct(req); err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"request validation failed", formatAuthValidationErrors(err))
		return
	}

	user, err := h.svc.Register(r.Context(), req.Email, req.Password)
	if err != nil {
		if errors.Is(err, ErrEmailTaken) {
			httpx.WriteError(w, h.log, http.StatusConflict, "EMAIL_TAKEN", "email is already registered")
			return
		}
		if errors.Is(err, ErrWeakPassword) {
			httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR", err.Error())
			return
		}
		h.log.Error("register user failed", slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to register user")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusCreated, user)
}

// Login handles POST /v1/auth/login.
func (h *Handler) Login(w http.ResponseWriter, r *http.Request) {
	var req loginRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}

	if err := h.validate.Struct(req); err != nil {
		httpx.WriteError(w, h.log, http.StatusUnprocessableEntity, "VALIDATION_ERROR",
			"request validation failed", formatAuthValidationErrors(err))
		return
	}

	res, err := h.svc.Login(r.Context(), req.Email, req.Password)
	if err != nil {
		if errors.Is(err, ErrInvalidCredentials) {
			httpx.WriteError(w, h.log, http.StatusUnauthorized, "INVALID_CREDENTIALS", "invalid email or password")
			return
		}
		h.log.Error("login failed", slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "failed to login")
		return
	}

	httpx.WriteJSON(w, h.log, http.StatusOK, res)
}

func formatAuthValidationErrors(err error) map[string]string {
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
