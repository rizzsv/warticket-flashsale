// Package dlq serves the admin view of the dead-letter queues (W4-06): peek at what failed and why, and replay
// it to the queue it came from once the cause is fixed. See docs/messaging.md § Retry & DLQ.
package dlq

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-chi/chi/v5"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

// Limits of the query parameter limit.
const (
	DefaultPeekLimit   = 20
	MaxPeekLimit       = 100
	DefaultReplayLimit = 100
	MaxReplayLimit     = 1000
)

const (
	peekTimeout   = 5 * time.Second
	replayTimeout = 30 * time.Second
	// maxBodyJSON is the largest body shown as JSON; larger or non-JSON bodies are shown as text, cut to
	// maxBodyText bytes.
	maxBodyJSON = 64 << 10
	maxBodyText = 4 << 10
)

// Broker is what the handler needs from RabbitMQ; *mq.Client implements it.
type Broker interface {
	Peek(ctx context.Context, queue string, limit int) ([]mq.Delivery, int, error)
	Replay(ctx context.Context, from, exchange, routingKey string, limit int) (mq.ReplayResult, error)
}

// Handler serves GET /v1/admin/dlq/{queue} and POST /v1/admin/dlq/{queue}/replay.
type Handler struct {
	broker Broker // nil when the process has no broker client
	log    *slog.Logger
}

// NewHandler returns a Handler. A nil broker answers 503.
func NewHandler(broker Broker, log *slog.Logger) *Handler { return &Handler{broker: broker, log: log} }

// RegisterRoutes mounts the endpoints behind adminMiddlewares (authentication + admin role).
func (h *Handler) RegisterRoutes(r chi.Router, adminMiddlewares ...func(http.Handler) http.Handler) {
	r.Group(func(admin chi.Router) {
		for _, mw := range adminMiddlewares {
			if mw != nil {
				admin.Use(mw)
			}
		}
		admin.Get("/v1/admin/dlq/{queue}", h.peek)
		admin.Post("/v1/admin/dlq/{queue}/replay", h.replay)
	})
}

// Message is one dead-lettered message as the admin sees it.
type Message struct {
	MessageID      string          `json:"message_id"`
	Type           string          `json:"type"`
	Reason         string          `json:"dead_letter_reason,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	RetryCount     int             `json:"retry_count"`
	ReplayCount    int             `json:"replay_count"`
	DeadLetteredAt string          `json:"dead_lettered_at,omitempty"`
	Body           json.RawMessage `json:"body,omitempty"`
	BodyText       string          `json:"body_text,omitempty"`
}

type peekResponse struct {
	Queue           string    `json:"queue"`
	DeadLetterQueue string    `json:"dead_letter_queue"`
	Depth           int       `json:"depth"`
	Messages        []Message `json:"messages"`
}

type replayResponse struct {
	Queue     string `json:"queue"`
	ReplayID  string `json:"replay_id"`
	Replayed  int    `json:"replayed"`
	Remaining int    `json:"remaining"`
}

func (h *Handler) peek(w http.ResponseWriter, r *http.Request) {
	queue, limit, ok := h.params(w, r, DefaultPeekLimit, MaxPeekLimit)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), peekTimeout)
	defer cancel()
	ds, depth, err := h.broker.Peek(ctx, messaging.DeadLetterQueue(queue), limit)
	if err != nil {
		h.brokerError(w, r, "peek at dead-letter queue failed", queue, err)
		return
	}
	resp := peekResponse{Queue: queue, DeadLetterQueue: messaging.DeadLetterQueue(queue), Depth: depth, Messages: make([]Message, 0, len(ds))}
	for _, d := range ds {
		resp.Messages = append(resp.Messages, messageOf(d))
	}
	httpx.WriteJSON(w, h.log, http.StatusOK, resp)
}

func (h *Handler) replay(w http.ResponseWriter, r *http.Request) {
	queue, limit, ok := h.params(w, r, DefaultReplayLimit, MaxReplayLimit)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), replayTimeout)
	defer cancel()
	res, err := h.broker.Replay(ctx, messaging.DeadLetterQueue(queue), messaging.ExchangeOrders,
		messaging.RequeueRoutingKey(queue), limit)
	attrs := []any{slog.String("queue", queue), slog.String("replay_id", res.ID), slog.Int("replayed", res.Replayed),
		slog.String("admin_id", adminID(r))}
	if err != nil {
		h.brokerError(w, r, "dead-letter replay failed", queue, err, attrs...)
		return
	}
	h.log.Warn("dead-letter queue replayed", append(attrs, slog.Int("remaining", res.Remaining))...)
	httpx.WriteJSON(w, h.log, http.StatusOK, replayResponse{Queue: queue, ReplayID: res.ID, Replayed: res.Replayed, Remaining: res.Remaining})
}

// params validates {queue} (only the application's work queues) and ?limit.
func (h *Handler) params(w http.ResponseWriter, r *http.Request, def, maxLimit int) (string, int, bool) {
	queue := chi.URLParam(r, "queue")
	if !messaging.IsConsumerQueue(queue) {
		httpx.WriteError(w, h.log, http.StatusNotFound, "UNKNOWN_QUEUE", "queue must be one of the work queues, e.g. order.paid.ticket")
		return "", 0, false
	}
	limit := def
	if s := r.URL.Query().Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > maxLimit {
			httpx.WriteError(w, h.log, http.StatusBadRequest, "INVALID_LIMIT", "limit must be between 1 and "+strconv.Itoa(maxLimit))
			return "", 0, false
		}
		limit = n
	}
	if h.broker == nil {
		httpx.WriteError(w, h.log, http.StatusServiceUnavailable, "BROKER_UNAVAILABLE", "message broker is not configured")
		return "", 0, false
	}
	return queue, limit, true
}

func (h *Handler) brokerError(w http.ResponseWriter, r *http.Request, msg, queue string, err error, attrs ...any) {
	attrs = append(attrs, slog.String("queue", queue), slog.String("error", err.Error()))
	if errors.Is(err, context.DeadlineExceeded) && r.Context().Err() == nil {
		h.log.Warn(msg, attrs...)
		httpx.WriteError(w, h.log, http.StatusServiceUnavailable, "BROKER_UNAVAILABLE", "message broker is not reachable")
		return
	}
	h.log.Error(msg, attrs...)
	httpx.WriteError(w, h.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
}

func messageOf(d mq.Delivery) Message {
	m := Message{
		MessageID:      d.MessageID,
		Type:           d.Type,
		Reason:         mq.HeaderString(d.Headers, mq.HeaderDeadLetterReason),
		LastError:      mq.HeaderString(d.Headers, mq.HeaderLastError),
		RetryCount:     mq.RetryCount(d.Headers),
		ReplayCount:    mq.ReplayCount(d.Headers),
		DeadLetteredAt: mq.HeaderString(d.Headers, mq.HeaderDeadLetteredAt),
	}
	if m.Reason == "" {
		// Rejected by the broker's dead-letter exchange (no retry policy, or the retry copy failed to publish).
		m.Reason = mq.HeaderString(d.Headers, "x-first-death-reason")
	}
	if len(d.Body) <= maxBodyJSON && json.Valid(d.Body) {
		m.Body = json.RawMessage(d.Body)
		return m
	}
	text := d.Body
	if len(text) > maxBodyText {
		text = text[:maxBodyText]
	}
	m.BodyText = strings.ToValidUTF8(string(text), string(utf8.RuneError))
	return m
}

func adminID(r *http.Request) string {
	if id, ok := auth.UserFromContext(r.Context()); ok {
		return id.UserID.String()
	}
	return ""
}
