// Package paysim is a deliberately unreliable payment gateway simulator for development, load and
// end-to-end tests. It creates payment intents, settles them on request (or automatically), and delivers
// HMAC-signed webhooks with random delay, duplicates and retries. It is not a payment system: intents live
// in memory and are lost on restart.
package paysim

import (
	"crypto/rand"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// IntentStatus is the lifecycle state of an intent inside the simulator.
type IntentStatus string

// Intent states. An intent is settled at most once.
const (
	IntentPending IntentStatus = "PENDING"
	IntentPaid    IntentStatus = "PAID"
	IntentFailed  IntentStatus = "FAILED"
)

var (
	// ErrIntentNotFound is returned for an unknown payment reference.
	ErrIntentNotFound = errors.New("payment intent not found")
	// ErrKeyReused is returned when an Idempotency-Key is replayed with a different payload.
	ErrKeyReused = errors.New("idempotency key reused with a different payload")
	// ErrAlreadySettled is returned when paying an intent that is already PAID or FAILED.
	ErrAlreadySettled = errors.New("payment intent already settled")
)

// CreateIntentInput is the validated content of POST /intents. Its fields are the idempotency fingerprint.
type CreateIntentInput struct {
	OrderID     uuid.UUID
	AmountIDR   int64
	CallbackURL string
}

// Intent is a payment intent as stored by the simulator.
type Intent struct {
	Ref         string
	OrderID     uuid.UUID
	AmountIDR   int64
	CallbackURL string
	Status      IntentStatus
	CreatedAt   time.Time
}

// IntentStore keeps intents in memory. It implements decision C6: an Idempotency-Key maps to exactly one
// intent, so a retried or concurrent POST /intents with the same key and payload returns the same intent.
type IntentStore struct {
	mu    sync.Mutex
	byRef map[string]*Intent
	byKey map[string]keyedIntent
	now   func() time.Time
}

type keyedIntent struct {
	ref   string
	input CreateIntentInput
}

// NewIntentStore returns an empty store.
func NewIntentStore() *IntentStore {
	return &IntentStore{
		byRef: map[string]*Intent{},
		byKey: map[string]keyedIntent{},
		now:   time.Now,
	}
}

// Create returns the intent for key, creating it when the key is new. created reports whether this call
// created it. An empty key disables deduplication. The same key with a different payload is ErrKeyReused,
// mirroring the API's own Idempotency-Key contract (W3-01).
func (s *IntentStore) Create(key string, in CreateIntentInput) (intent Intent, created bool, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if key != "" {
		if existing, ok := s.byKey[key]; ok {
			if existing.input != in {
				return Intent{}, false, ErrKeyReused
			}
			return *s.byRef[existing.ref], false, nil
		}
	}

	it := &Intent{
		Ref:         newPaymentRef(),
		OrderID:     in.OrderID,
		AmountIDR:   in.AmountIDR,
		CallbackURL: in.CallbackURL,
		Status:      IntentPending,
		CreatedAt:   s.now().UTC(),
	}
	s.byRef[it.Ref] = it
	if key != "" {
		s.byKey[key] = keyedIntent{ref: it.Ref, input: in}
	}
	return *it, true, nil
}

// Settle moves a PENDING intent to status (PAID or FAILED). It succeeds once per intent.
func (s *IntentStore) Settle(ref string, status IntentStatus) (Intent, error) {
	if status != IntentPaid && status != IntentFailed {
		return Intent{}, errors.New("settle status must be PAID or FAILED")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.byRef[ref]
	if !ok {
		return Intent{}, ErrIntentNotFound
	}
	if it.Status != IntentPending {
		return Intent{}, ErrAlreadySettled
	}
	it.Status = status
	return *it, nil
}

// Get returns a copy of the intent for ref.
func (s *IntentStore) Get(ref string) (Intent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	it, ok := s.byRef[ref]
	if !ok {
		return Intent{}, ErrIntentNotFound
	}
	return *it, nil
}

// Count returns the number of intents created so far.
func (s *IntentStore) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byRef)
}

// newPaymentRef returns an unguessable reference such as pay_4hq3...; 26 base32 characters carry 130 bits.
func newPaymentRef() string {
	return "pay_" + strings.ToLower(rand.Text())
}
