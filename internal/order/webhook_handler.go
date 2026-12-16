package order

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

// maxWebhookBodyBytes bounds the raw webhook body read before verification.
const maxWebhookBodyBytes = 64 << 10

// PaymentProcessor applies a verified payment event.
type PaymentProcessor interface {
	Process(ctx context.Context, ev PaymentEvent) (WebhookResult, error)
}

// WebhookVerifier checks a webhook signature over the raw body.
type WebhookVerifier interface {
	Verify(timestamp, signature string, body []byte, now time.Time) error
}

// WebhookHandler serves POST /v1/webhooks/payment. It is authenticated by HMAC, not by a user token.
type WebhookHandler struct {
	proc     PaymentProcessor
	verifier WebhookVerifier
	log      *slog.Logger
	now      func() time.Time
}

// NewWebhookHandler returns a WebhookHandler.
func NewWebhookHandler(proc PaymentProcessor, verifier WebhookVerifier, log *slog.Logger) *WebhookHandler {
	return &WebhookHandler{proc: proc, verifier: verifier, log: log, now: time.Now}
}

// RegisterRoutes mounts the payment webhook.
func (h *WebhookHandler) RegisterRoutes(r chi.Router) {
	r.Post("/v1/webhooks/payment", h.receive)
}

type webhookResponse struct {
	EventID string         `json:"event_id"`
	Status  string         `json:"status"`
	Outcome WebhookOutcome `json:"outcome,omitempty"`
}

func (h *WebhookHandler) receive(w http.ResponseWriter, r *http.Request) {
	// Step 1: the signature covers the exact bytes received, so the body is read raw before any parsing.
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxWebhookBodyBytes))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			httpx.WriteError(w, h.log, http.StatusRequestEntityTooLarge, "PAYLOAD_TOO_LARGE", "webhook body too large")
			return
		}
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_PAYLOAD", "could not read webhook body")
		return
	}

	if err := h.verifier.Verify(r.Header.Get(webhooksig.HeaderTimestamp), r.Header.Get(webhooksig.HeaderSignature), body, h.now()); err != nil {
		// The reason is logged for operators but never returned: a caller learns only that it was rejected.
		h.log.Warn("payment webhook rejected", slog.String("reason", signatureFailure(err)),
			slog.String("remote_addr", r.RemoteAddr))
		httpx.WriteError(w, h.log, http.StatusUnauthorized, "INVALID_SIGNATURE", "invalid webhook signature")
		return
	}

	var ev PaymentEvent
	if err := json.NewDecoder(bytes.NewReader(body)).Decode(&ev); err != nil {
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_PAYLOAD", "webhook body is not a payment event")
		return
	}

	res, err := h.proc.Process(r.Context(), ev)
	switch {
	case errors.Is(err, ErrInvalidEvent):
		httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_PAYLOAD", err.Error())
		return
	case err != nil:
		// 5xx makes the gateway retry; nothing was committed.
		h.log.Error("payment webhook processing failed", slog.String("event_id", ev.EventID), slog.String("error", err.Error()))
		httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
		return
	}

	resp := webhookResponse{EventID: ev.EventID, Status: "processed", Outcome: res.Outcome}
	if res.Duplicate {
		resp = webhookResponse{EventID: ev.EventID, Status: "duplicate"}
	}
	// Step 7: always 2xx once committed, including outcomes that change nothing, so the gateway stops retrying.
	httpx.WriteJSON(w, h.log, http.StatusOK, resp)
}

func signatureFailure(err error) string {
	switch {
	case errors.Is(err, webhooksig.ErrMissingHeader):
		return "missing_header"
	case errors.Is(err, webhooksig.ErrMalformed):
		return "malformed_header"
	case errors.Is(err, webhooksig.ErrStale):
		return "stale_timestamp"
	case errors.Is(err, webhooksig.ErrBadSignature):
		return "bad_signature"
	default:
		return "unknown"
	}
}
