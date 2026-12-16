package report

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	reportdb "github.com/rizzsv/warticket-flashsale/internal/report/db"
)

// ErrEventNotFound means the event does not exist.
var ErrEventNotFound = errors.New("event not found")

// EventSummary is an event's sales as the read model has them.
type EventSummary struct {
	EventID     uuid.UUID
	EventName   string
	TicketsSold int64
	RevenueIDR  int64
	Categories  []CategorySummary
}

// CategorySummary is one category's sales. UpdatedAt is nil before its first sale.
type CategorySummary struct {
	CategoryID   uuid.UUID
	CategoryName string
	TicketsSold  int64
	RevenueIDR   int64
	OrdersCount  int64
	UpdatedAt    *time.Time
}

// Mismatch is an (event, category) where the read model and the orders disagree.
type Mismatch struct {
	EventID, CategoryID                   uuid.UUID
	DirectTicketsSold, SummaryTicketsSold int64
	DirectRevenueIDR, SummaryRevenueIDR   int64
	DirectOrdersCount, SummaryOrdersCount int64
}

// Comparison is the result of Compare.
type Comparison struct {
	Rows       int // (event, category) pairs seen on either side
	Mismatches []Mismatch
}

// Store reads the read model.
type Store struct{ q *reportdb.Queries }

// NewStore returns a Store.
func NewStore(db reportdb.DBTX) *Store { return &Store{q: reportdb.New(db)} }

// EventSummary returns the sales of every category of eventID (zero for categories without sales).
func (s *Store) EventSummary(ctx context.Context, eventID uuid.UUID) (EventSummary, error) {
	name, err := s.q.GetEventName(ctx, eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return EventSummary{}, ErrEventNotFound
	}
	if err != nil {
		return EventSummary{}, fmt.Errorf("load event: %w", err)
	}
	rows, err := s.q.ListEventSummary(ctx, eventID)
	if err != nil {
		return EventSummary{}, fmt.Errorf("list summary: %w", err)
	}
	out := EventSummary{EventID: eventID, EventName: name, Categories: make([]CategorySummary, 0, len(rows))}
	for _, r := range rows {
		c := CategorySummary{CategoryID: r.CategoryID, CategoryName: r.CategoryName, TicketsSold: r.TicketsSold,
			RevenueIDR: r.RevenueIdr, OrdersCount: r.OrdersCount}
		if r.UpdatedAt.Valid {
			t := r.UpdatedAt.Time.UTC()
			c.UpdatedAt = &t
		}
		out.TicketsSold += r.TicketsSold
		out.RevenueIDR += r.RevenueIdr
		out.Categories = append(out.Categories, c)
	}
	return out, nil
}

// Compare checks sales_summary against a direct count over PAID orders (make verify-summary). Run it when the
// queues are drained: an order paid a moment ago may not be in the read model yet.
func (s *Store) Compare(ctx context.Context) (Comparison, error) {
	rows, err := s.q.CompareSummaryWithOrders(ctx)
	if err != nil {
		return Comparison{}, fmt.Errorf("compare summary: %w", err)
	}
	out := Comparison{Rows: len(rows)}
	for _, r := range rows {
		if r.DirectTicketsSold != r.SummaryTicketsSold || r.DirectRevenueIdr != r.SummaryRevenueIdr ||
			r.DirectOrdersCount != r.SummaryOrdersCount {
			out.Mismatches = append(out.Mismatches, Mismatch{
				EventID: r.EventID, CategoryID: r.CategoryID,
				DirectTicketsSold: r.DirectTicketsSold, SummaryTicketsSold: r.SummaryTicketsSold,
				DirectRevenueIDR: r.DirectRevenueIdr, SummaryRevenueIDR: r.SummaryRevenueIdr,
				DirectOrdersCount: r.DirectOrdersCount, SummaryOrdersCount: r.SummaryOrdersCount,
			})
		}
	}
	return out, nil
}
