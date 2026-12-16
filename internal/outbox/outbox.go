// Package outbox implements the transactional outbox (W4-02). A domain change and the event that announces
// it are written in the same PostgreSQL transaction, so either both exist or neither does. The relay (W4-03)
// later publishes unpublished rows to RabbitMQ. Downstream delivery is at-least-once: consumers deduplicate
// by the event ID, which is also the AMQP message ID.
//
// Add takes a pgx.Tx, not a pool or a generic DBTX, so an event can only be written inside a transaction.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	outboxdb "github.com/rizzsv/warticket-flashsale/internal/outbox/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

var (
	// ErrInvalidEvent means the event is missing a field or its payload is not a JSON object.
	ErrInvalidEvent = errors.New("outbox: invalid event")
	// ErrDuplicateEvent means the event (same ID, or the same order event type for the same order) was
	// already written. The caller's transaction must not commit.
	ErrDuplicateEvent = errors.New("outbox: duplicate event")
)

// Event is one row of outbox_events.
type Event struct {
	// ID identifies the event end to end (outbox row, AMQP message ID, consumer deduplication). A zero ID is
	// replaced by a new random one.
	ID            uuid.UUID
	AggregateType string
	AggregateID   uuid.UUID
	// Type is the event name and the routing key, e.g. "order.paid".
	Type string
	// Payload is marshalled to JSON and must encode as an object.
	Payload any
}

// Writer is the signature of Add, for services that want to substitute it in unit tests. It still takes a
// pgx.Tx, so substitutes keep the "inside a transaction" contract.
type Writer func(ctx context.Context, tx pgx.Tx, ev Event) error

var _ Writer = Add

// Add writes ev on tx. It does not commit: the event becomes visible to the relay only when the caller's
// transaction commits, and disappears with it on rollback.
func Add(ctx context.Context, tx pgx.Tx, ev Event) error {
	if tx == nil {
		return fmt.Errorf("%w: nil transaction", ErrInvalidEvent)
	}
	payload, err := validate(&ev)
	if err != nil {
		return err
	}
	err = outboxdb.New(tx).InsertOutboxEvent(ctx, outboxdb.InsertOutboxEventParams{
		ID:            ev.ID,
		AggregateType: ev.AggregateType,
		AggregateID:   ev.AggregateID,
		EventType:     ev.Type,
		Payload:       payload,
	})
	if err != nil {
		if postgres.IsUniqueViolation(err) {
			return fmt.Errorf("%w: %s for %s %s", ErrDuplicateEvent, ev.Type, ev.AggregateType, ev.AggregateID)
		}
		return fmt.Errorf("insert outbox event %s: %w", ev.Type, err)
	}
	return nil
}

// validate fills a missing ID and returns the encoded payload.
func validate(ev *Event) ([]byte, error) {
	switch {
	case ev.AggregateType == "":
		return nil, fmt.Errorf("%w: aggregate type", ErrInvalidEvent)
	case ev.AggregateID == uuid.Nil:
		return nil, fmt.Errorf("%w: aggregate id", ErrInvalidEvent)
	case ev.Type == "":
		return nil, fmt.Errorf("%w: type", ErrInvalidEvent)
	}
	payload, err := json.Marshal(ev.Payload)
	if err != nil {
		return nil, fmt.Errorf("%w: encode payload: %w", ErrInvalidEvent, err)
	}
	if len(payload) == 0 || payload[0] != '{' {
		return nil, fmt.Errorf("%w: payload must be a JSON object", ErrInvalidEvent)
	}
	if ev.ID == uuid.Nil {
		ev.ID = uuid.New()
	}
	return payload, nil
}
