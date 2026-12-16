package ticket

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	ticketdb "github.com/rizzsv/warticket-flashsale/internal/ticket/db"
)

// ErrOrderNotFound means the order does not exist or belongs to someone else (the API does not tell the two
// apart, so order IDs cannot be probed).
var ErrOrderNotFound = errors.New("order not found")

// OrderTickets is an order's tickets as its buyer sees them.
type OrderTickets struct {
	OrderID     uuid.UUID
	OrderStatus string
	ConfirmedAt *time.Time
	EmailSentAt *time.Time
	Tickets     []Ticket
}

// Ticket is one issued ticket.
type Ticket struct {
	ID           uuid.UUID
	Seq          int32
	Code         string
	EventID      uuid.UUID
	EventName    string
	CategoryID   uuid.UUID
	CategoryName string
	IssuedAt     time.Time
	QRPNG        []byte
}

// Reader serves GET /v1/orders/{id}/tickets.
type Reader struct{ q *ticketdb.Queries }

// NewReader returns a Reader.
func NewReader(db ticketdb.DBTX) *Reader { return &Reader{q: ticketdb.New(db)} }

// OrderTickets returns the tickets of userID's order. Tickets are empty until the consumer has issued them.
func (r *Reader) OrderTickets(ctx context.Context, userID, orderID uuid.UUID) (OrderTickets, error) {
	o, err := r.q.GetOrderForTickets(ctx, orderID)
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && o.UserID != userID) {
		return OrderTickets{}, ErrOrderNotFound
	}
	if err != nil {
		return OrderTickets{}, fmt.Errorf("load order: %w", err)
	}
	out := OrderTickets{OrderID: o.ID, OrderStatus: o.Status, Tickets: []Ticket{}}
	if o.ConfirmedAt.Valid {
		t := o.ConfirmedAt.Time.UTC()
		out.ConfirmedAt = &t
	}
	email, err := r.q.GetTicketEmail(ctx, orderID)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return OrderTickets{}, fmt.Errorf("load ticket email: %w", err)
	case email.EmailSentAt.Valid:
		t := email.EmailSentAt.Time.UTC()
		out.EmailSentAt = &t
	}
	rows, err := r.q.ListOrderTickets(ctx, orderID)
	if err != nil {
		return OrderTickets{}, fmt.Errorf("list tickets: %w", err)
	}
	for _, t := range rows {
		out.Tickets = append(out.Tickets, Ticket{
			ID: t.ID, Seq: t.Seq, Code: t.Code, EventID: t.EventID, EventName: t.EventName, CategoryID: t.CategoryID,
			CategoryName: t.CategoryName, IssuedAt: t.IssuedAt.UTC(), QRPNG: t.QrPng,
		})
	}
	return out, nil
}
