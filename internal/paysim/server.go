package paysim

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

const (
	// HeaderIdempotencyKey deduplicates POST /intents (decision C6).
	HeaderIdempotencyKey = "Idempotency-Key"
	// HeaderReplayed marks a POST /intents answer that returned an existing intent.
	HeaderReplayed = "Idempotent-Replayed"

	maxIdempotencyKeyLen = 255
	maxCallbackURLLen    = 2048
	maxRequestBytes      = 64 << 10
)

// Chaos holds the deliberately unfriendly behaviour of the simulator.
type Chaos struct {
	// AutoPay settles every new intent immediately (load tests).
	AutoPay bool
	// FailRate is the probability in [0,1] that a payment without an explicit result fails.
	FailRate float64
	// DuplicateRate is the probability in [0,1] that a webhook is delivered twice with the same event_id.
	DuplicateRate float64
	// DelayMax is the upper bound of the uniform random delay before each webhook delivery.
	DelayMax time.Duration
}

// Random returns uniformly distributed values in [0,1). Tests inject a deterministic one.
type Random interface {
	Float64() float64
}

// Scheduler delivers webhooks in the background.
type Scheduler interface {
	Schedule(callbackURL string, ev Event, delay time.Duration)
}

// Server is the simulator's HTTP API.
type Server struct {
	store     *IntentStore
	scheduler Scheduler
	chaos     Chaos
	random    Random
	log       *slog.Logger
	now       func() time.Time
}

// NewServer returns a Server. random may be nil to use crypto/rand.
func NewServer(store *IntentStore, scheduler Scheduler, chaos Chaos, random Random, log *slog.Logger) *Server {
	if random == nil {
		random = cryptoRandom{}
	}
	return &Server{store: store, scheduler: scheduler, chaos: chaos, random: random, log: log, now: time.Now}
}

// Handler returns the router: POST /intents, POST /intents/{ref}/pay, GET /healthz.
func (s *Server) Handler() http.Handler {
	r := chi.NewRouter()
	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		httpx.WriteJSON(w, s.log, http.StatusOK, map[string]string{"status": "ok"})
	})
	r.Post("/intents", s.createIntent)
	r.Post("/intents/{ref}/pay", s.payIntent)
	return r
}

type createIntentRequest struct {
	OrderID     uuid.UUID `json:"order_id"`
	AmountIDR   int64     `json:"amount"`
	CallbackURL string    `json:"callback_url"`
}

type intentResponse struct {
	PaymentRef string       `json:"payment_ref"`
	OrderID    uuid.UUID    `json:"order_id"`
	AmountIDR  int64        `json:"amount"`
	Status     IntentStatus `json:"status"`
}

func (s *Server) createIntent(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimSpace(r.Header.Get(HeaderIdempotencyKey))
	if len(key) > maxIdempotencyKeyLen {
		httpx.WriteError(w, s.log, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY", "Idempotency-Key is too long")
		return
	}
	var req createIntentRequest
	if err := httpx.ReadJSONWithLimit(w, r, &req, maxRequestBytes); err != nil {
		httpx.WriteError(w, s.log, http.StatusBadRequest, "INVALID_REQUEST", err.Error())
		return
	}
	if msg := validateCreate(req); msg != "" {
		httpx.WriteError(w, s.log, http.StatusBadRequest, "INVALID_REQUEST", msg)
		return
	}

	intent, created, err := s.store.Create(key, CreateIntentInput{
		OrderID: req.OrderID, AmountIDR: req.AmountIDR, CallbackURL: req.CallbackURL,
	})
	if errors.Is(err, ErrKeyReused) {
		httpx.WriteError(w, s.log, http.StatusUnprocessableEntity, "IDEMPOTENCY_KEY_REUSED",
			"Idempotency-Key was already used with a different payload")
		return
	}
	if err != nil {
		httpx.WriteError(w, s.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
		return
	}

	status := http.StatusCreated
	if !created {
		status = http.StatusOK
		w.Header().Set(HeaderReplayed, "true")
	} else {
		s.log.Info("intent created", slog.String("payment_ref", intent.Ref), slog.String("order_id", intent.OrderID.String()))
		if s.chaos.AutoPay {
			settled, _, err := s.settle(intent.Ref, s.randomResult())
			if err != nil {
				s.log.Error("auto-pay failed", slog.String("payment_ref", intent.Ref), slog.String("error", err.Error()))
			} else {
				intent = settled
			}
		}
	}
	httpx.WriteJSON(w, s.log, status, intentResponse{
		PaymentRef: intent.Ref, OrderID: intent.OrderID, AmountIDR: intent.AmountIDR, Status: intent.Status,
	})
}

type payResponse struct {
	PaymentRef string       `json:"payment_ref"`
	Status     IntentStatus `json:"status"`
	EventID    string       `json:"event_id"`
}

func (s *Server) payIntent(w http.ResponseWriter, r *http.Request) {
	var result IntentStatus
	switch r.URL.Query().Get("result") {
	case "success":
		result = IntentPaid
	case "failed":
		result = IntentFailed
	case "":
		result = s.randomResult()
	default:
		httpx.WriteError(w, s.log, http.StatusBadRequest, "INVALID_RESULT", "result must be success or failed")
		return
	}

	intent, eventID, err := s.settle(chi.URLParam(r, "ref"), result)
	switch {
	case errors.Is(err, ErrIntentNotFound):
		httpx.WriteError(w, s.log, http.StatusNotFound, "NOT_FOUND", "payment intent not found")
	case errors.Is(err, ErrAlreadySettled):
		httpx.WriteError(w, s.log, http.StatusConflict, "ALREADY_SETTLED", "payment intent already settled")
	case err != nil:
		httpx.WriteError(w, s.log, http.StatusInternalServerError, "INTERNAL_ERROR", "internal error")
	default:
		httpx.WriteJSON(w, s.log, http.StatusAccepted, payResponse{PaymentRef: intent.Ref, Status: intent.Status, EventID: eventID})
	}
}

// settle records the result and schedules its webhook, sometimes twice with the same event_id.
func (s *Server) settle(ref string, result IntentStatus) (Intent, string, error) {
	intent, err := s.store.Settle(ref, result)
	if err != nil {
		return Intent{}, "", err
	}
	ev := Event{
		EventID:    uuid.NewString(),
		PaymentRef: intent.Ref,
		OrderID:    intent.OrderID,
		Status:     EventFailed,
		AmountIDR:  intent.AmountIDR,
	}
	if result == IntentPaid {
		paidAt := s.now().UTC()
		ev.Status = EventPaid
		ev.PaidAt = &paidAt
	}
	s.scheduler.Schedule(intent.CallbackURL, ev, s.randomDelay())
	duplicated := s.random.Float64() < s.chaos.DuplicateRate
	if duplicated {
		s.scheduler.Schedule(intent.CallbackURL, ev, s.randomDelay())
	}
	s.log.Info("intent settled", slog.String("payment_ref", intent.Ref), slog.String("status", ev.Status),
		slog.String("event_id", ev.EventID), slog.Bool("duplicated", duplicated))
	return intent, ev.EventID, nil
}

func (s *Server) randomResult() IntentStatus {
	if s.random.Float64() < s.chaos.FailRate {
		return IntentFailed
	}
	return IntentPaid
}

func (s *Server) randomDelay() time.Duration {
	if s.chaos.DelayMax <= 0 {
		return 0
	}
	return time.Duration(s.random.Float64() * float64(s.chaos.DelayMax))
}

func validateCreate(req createIntentRequest) string {
	if req.OrderID == uuid.Nil {
		return "order_id is required"
	}
	if req.AmountIDR <= 0 {
		return "amount must be positive"
	}
	if len(req.CallbackURL) > maxCallbackURLLen || !isAbsoluteHTTPURL(req.CallbackURL) {
		return "callback_url must be an absolute http(s) URL"
	}
	return ""
}

func isAbsoluteHTTPURL(raw string) bool {
	u, err := url.Parse(raw)
	return err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Host != "" && u.User == nil
}

// cryptoRandom draws from crypto/rand, so chaos decisions cannot be predicted from earlier ones.
type cryptoRandom struct{}

func (cryptoRandom) Float64() float64 {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		// crypto/rand.Read is documented to never return an error since Go 1.24; keep the guard explicit.
		panic("crypto/rand unavailable: " + err.Error())
	}
	return float64(binary.BigEndian.Uint64(b[:])>>11) / (1 << 53)
}
