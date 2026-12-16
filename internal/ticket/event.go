package ticket

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

const (
	eventOrderPaid   = "order.paid"
	paidEventVersion = 1
	// maxTicketsPerOrder bounds one message's work. Reservations allow 4 seats; this only rejects nonsense.
	maxTicketsPerOrder = 100
)

// ErrInvalidMessage marks a message that can never be processed (bad envelope or payload). Retrying it will
// not help: it wraps mq.ErrPermanent, so the consumer dead-letters it without retries (W4-06).
var ErrInvalidMessage = fmt.Errorf("invalid order.paid message: %w", mq.ErrPermanent)

// paidEvent is the consumer's view of the order.paid payload (docs/events.md). It is declared here, not
// imported from the order module, so the contract is the JSON; a test checks it against order.PaidEvent.
type paidEvent struct {
	Version   int        `json:"version"`
	OrderID   uuid.UUID  `json:"order_id"`
	UserID    uuid.UUID  `json:"user_id"`
	UserEmail string     `json:"user_email"`
	Items     []paidItem `json:"items"`
	AmountIDR int64      `json:"amount"`
	PaidAt    time.Time  `json:"paid_at"`
}

type paidItem struct {
	EventID      uuid.UUID `json:"event_id"`
	EventName    string    `json:"event_name"`
	CategoryID   uuid.UUID `json:"category_id"`
	CategoryName string    `json:"category_name"`
	Qty          int32     `json:"qty"`
}

func (e paidEvent) ticketCount() int {
	n := 0
	for _, it := range e.Items {
		n += int(it.Qty)
	}
	return n
}

// decodePaid validates an order.paid delivery. The envelope ID must be the AMQP message ID: it is what the
// consumers deduplicate on.
func decodePaid(d mq.Delivery) (paidEvent, error) {
	var env struct {
		ID      string          `json:"id"`
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(d.Body, &env); err != nil {
		return paidEvent{}, fmt.Errorf("%w: envelope: %v", ErrInvalidMessage, err)
	}
	switch {
	case d.MessageID == "":
		return paidEvent{}, fmt.Errorf("%w: no message id", ErrInvalidMessage)
	case env.ID != d.MessageID:
		return paidEvent{}, fmt.Errorf("%w: envelope id %q is not the message id %q", ErrInvalidMessage, env.ID, d.MessageID)
	case env.Type != eventOrderPaid:
		return paidEvent{}, fmt.Errorf("%w: type %q", ErrInvalidMessage, env.Type)
	}
	var ev paidEvent
	if err := json.Unmarshal(env.Payload, &ev); err != nil {
		return paidEvent{}, fmt.Errorf("%w: payload: %v", ErrInvalidMessage, err)
	}
	if err := ev.validate(); err != nil {
		return paidEvent{}, fmt.Errorf("%w: %v", ErrInvalidMessage, err)
	}
	return ev, nil
}

func (e paidEvent) validate() error {
	switch {
	case e.Version != paidEventVersion:
		return fmt.Errorf("unsupported version %d", e.Version)
	case e.OrderID == uuid.Nil || e.UserID == uuid.Nil:
		return errors.New("missing order_id or user_id")
	case len(e.Items) == 0:
		return errors.New("no items")
	}
	if _, err := mail.ParseAddress(e.UserEmail); err != nil {
		return errors.New("invalid user_email")
	}
	for _, it := range e.Items {
		if it.EventID == uuid.Nil || it.CategoryID == uuid.Nil || it.Qty < 1 {
			return errors.New("invalid item")
		}
	}
	if n := e.ticketCount(); n > maxTicketsPerOrder {
		return fmt.Errorf("%d tickets exceed the limit of %d", n, maxTicketsPerOrder)
	}
	return nil
}
