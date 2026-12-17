// Package waitingroom is the virtual waiting room in front of reservations (W5-01): users join an event's queue,
// the worker admits them in join order at ADMIT_RATE per second, and an admitted user gets a signed admission
// token that POST /v1/reservations requires. Design: docs/design/waiting-room.md.
package waitingroom

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
)

// Statuses of a user's place in the waiting room.
const (
	StatusWaiting  = "WAITING"
	StatusAdmitted = "ADMITTED"
	StatusSoldOut  = "SOLD_OUT"
)

// Limits of the admit rate an admin can set per event.
const (
	MinAdmitRate = 1
	MaxAdmitRate = 100000
)

var (
	// ErrEventNotFound means the event does not exist.
	ErrEventNotFound = errors.New("event not found")
	// ErrEventNotOnSale means the event is not published or its sale has ended; nobody can join its queue.
	ErrEventNotOnSale = errors.New("event is not on sale")
	// ErrNotInQueue means the user has no place in the event's queue and no live admission.
	ErrNotInQueue = errors.New("not in queue")
	// ErrInvalidRate means an admit rate outside [MinAdmitRate, MaxAdmitRate].
	ErrInvalidRate = errors.New("invalid admit rate")
)

// Config holds the waiting room settings shared by the API and the worker.
type Config struct {
	// DefaultAdmitRate is how many users per second are admitted when the event has no override.
	DefaultAdmitRate int
	// AdmissionTTL is how long an admission, and its token, lasts.
	AdmissionTTL time.Duration
	// Interval is how often the worker runs admissions; the rate does not depend on it.
	Interval time.Duration
}

// EventLookup returns an event; catalog.Service implements it with a short cache.
type EventLookup interface {
	GetEventDetail(ctx context.Context, eventID uuid.UUID) (catalog.EventDetail, error)
}

// View is the JSON answer of join and status.
type View struct {
	Status string `json:"status"`
	// Position is 1-based among waiting users (WAITING and SOLD_OUT).
	Position             int64      `json:"position,omitempty"`
	EstimatedWaitSeconds int64      `json:"estimated_wait_seconds,omitempty"`
	RetryAfterSeconds    int        `json:"retry_after_seconds,omitempty"`
	AdmissionToken       string     `json:"admission_token,omitempty"`
	ExpiresAt            *time.Time `json:"expires_at,omitempty"`
	AdmitRate            int        `json:"admit_rate"`
}

// Service serves join, status and the admin settings.
type Service struct {
	store  *Store
	signer *TokenSigner
	events EventLookup
	cfg    Config
	nowFn  func() time.Time
	// intn returns a uniform int in [0, n); it spreads retry_after (SpreadRetryAfter). Replaced in tests.
	intn func(n int) int
	log  *slog.Logger
}

// NewService returns a Service.
func NewService(store *Store, signer *TokenSigner, events EventLookup, cfg Config, log *slog.Logger) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{store: store, signer: signer, events: events, cfg: cfg, nowFn: time.Now, intn: cryptoIntN, log: log}
}

// Join puts the user in the event's queue, or keeps their place if they already are, and returns their status.
// A user who is admitted gets their admission back instead of a new place.
func (s *Service) Join(ctx context.Context, eventID, userID uuid.UUID) (View, error) {
	ev, err := s.events.GetEventDetail(ctx, eventID)
	if err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			return View{}, ErrEventNotFound
		}
		return View{}, fmt.Errorf("lookup event: %w", err)
	}
	if ev.Status != "PUBLISHED" || !s.nowFn().Before(ev.SaleEndsAt) {
		return View{}, ErrEventNotOnSale
	}
	p, err := s.store.Enter(ctx, eventID, userID, true)
	if err != nil {
		return View{}, err
	}
	return s.view(eventID, userID, p)
}

// Status returns the user's place without joining.
func (s *Service) Status(ctx context.Context, eventID, userID uuid.UUID) (View, error) {
	p, err := s.store.Enter(ctx, eventID, userID, false)
	if err != nil {
		return View{}, err
	}
	if !p.InQueue {
		return View{}, ErrNotInQueue
	}
	return s.view(eventID, userID, p)
}

func (s *Service) view(eventID, userID uuid.UUID, p Place) (View, error) {
	rate := s.rate(p.Rate)
	if p.Admitted {
		exp := s.nowFn().Add(p.AdmissionTTL).UTC().Truncate(time.Second)
		tok, err := s.signer.Issue(Admission{ID: p.AdmissionID, UserID: userID, EventID: eventID, ExpiresAt: exp})
		if err != nil {
			return View{}, err
		}
		return View{Status: StatusAdmitted, AdmissionToken: tok, ExpiresAt: &exp, AdmitRate: rate}, nil
	}
	wait := EstimatedWait(p.Position, rate)
	v := View{Status: StatusWaiting, Position: p.Position, EstimatedWaitSeconds: wait,
		RetryAfterSeconds: SpreadRetryAfter(RetryAfter(wait), s.intn), AdmitRate: rate}
	if p.SoldOut {
		// Admission is paused while every category is sold out; the place is kept in case stock comes back.
		v.Status, v.EstimatedWaitSeconds = StatusSoldOut, 0
	}
	return v, nil
}

func (s *Service) rate(override int) int {
	if override > 0 {
		return override
	}
	return s.cfg.DefaultAdmitRate
}

// QueueInfo is the admin view of an event's waiting room.
type QueueInfo struct {
	EventID   uuid.UUID `json:"event_id"`
	Waiting   int64     `json:"waiting"`
	Admitted  int64     `json:"admitted"`
	AdmitRate int       `json:"admit_rate"`
	// RateOverridden is true when an admin set the event's rate.
	RateOverridden bool `json:"rate_overridden"`
	SoldOut        bool `json:"sold_out"`
}

// Info returns the admin view of the event's queue.
func (s *Service) Info(ctx context.Context, eventID uuid.UUID) (QueueInfo, error) {
	st, err := s.store.Stats(ctx, eventID)
	if err != nil {
		return QueueInfo{}, err
	}
	return QueueInfo{EventID: eventID, Waiting: st.Waiting, Admitted: st.Admitted, AdmitRate: s.rate(st.Rate),
		RateOverridden: st.Rate > 0, SoldOut: st.SoldOut}, nil
}

// SetAdmitRate overrides the event's admit rate; the next admission run uses it.
func (s *Service) SetAdmitRate(ctx context.Context, eventID uuid.UUID, rate int) (QueueInfo, error) {
	if rate < MinAdmitRate || rate > MaxAdmitRate {
		return QueueInfo{}, ErrInvalidRate
	}
	if _, err := s.events.GetEventDetail(ctx, eventID); err != nil {
		if errors.Is(err, catalog.ErrNotFound) {
			return QueueInfo{}, ErrEventNotFound
		}
		return QueueInfo{}, fmt.Errorf("lookup event: %w", err)
	}
	if err := s.store.SetRate(ctx, eventID, rate); err != nil {
		return QueueInfo{}, err
	}
	return s.Info(ctx, eventID)
}

// EstimatedWait is position / rate in whole seconds, rounded up (W5-01 step 3).
func EstimatedWait(position int64, rate int) int64 {
	if position <= 0 || rate <= 0 {
		return 0
	}
	return (position + int64(rate) - 1) / int64(rate)
}

// SpreadRetryAfter turns a retry_after of r seconds into a uniform value in [⌈r/2⌉, r] (W5-05). Buyers who join in
// the same second at a sale opening otherwise all get the same answer (10 s when far) and come back in lockstep:
// the W5-05 load test saw status polls arrive in waves of ~4,000 every 10 s, and reservations and checkouts that
// landed in a wave took up to 10× longer. The upper bound stays r, so "at most every 10 s" still holds.
func SpreadRetryAfter(r int, intn func(n int) int) int {
	low := (r + 1) / 2
	if r <= 1 || intn == nil {
		return r
	}
	return low + intn(r-low+1)
}

// cryptoIntN is intn backed by crypto/rand (as mq.jitter); it falls back to n-1 (no spread) if that fails.
func cryptoIntN(n int) int {
	v, err := rand.Int(rand.Reader, big.NewInt(int64(n)))
	if err != nil {
		return n - 1
	}
	return int(v.Int64())
}

// RetryAfter is how long a waiting client should wait before asking again: often when its turn is near, at most
// every 10 s when it is far, so polling does not become the load the waiting room protects against.
func RetryAfter(waitSeconds int64) int {
	switch {
	case waitSeconds <= 2:
		return 1
	case waitSeconds >= 20:
		return 10
	default:
		return int((waitSeconds + 1) / 2)
	}
}
