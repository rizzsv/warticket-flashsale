// Package report keeps the sales read model (W4-05): the order.paid.report consumer adds every paid order to
// sales_summary, the admin summary endpoint reads it, and Compare checks it against a direct count over orders.
// The dashboard never counts orders during a sale; it reads one small table.
package report

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	reportdb "github.com/rizzsv/warticket-flashsale/internal/report/db"
)

// Consumer is the processed_messages.consumer name of the report consumer: the queue it reads.
const Consumer = messaging.QueueOrderPaidReport

const (
	eventOrderPaid   = "order.paid"
	paidEventVersion = 1
	maxItemQty       = 100
)

// ErrInvalidMessage marks a message that can never be processed. It wraps mq.ErrPermanent, so the consumer
// dead-letters it without retries (W4-06).
var ErrInvalidMessage = fmt.Errorf("invalid order.paid message: %w", mq.ErrPermanent)

// DB is what the consumer needs from PostgreSQL; *pgxpool.Pool implements it.
type DB interface {
	postgres.Beginner
	reportdb.DBTX
}

// paidEvent is the part of the order.paid payload (docs/events.md) the report reads.
type paidEvent struct {
	Version int        `json:"version"`
	OrderID uuid.UUID  `json:"order_id"`
	Items   []paidItem `json:"items"`
}

type paidItem struct {
	EventID      uuid.UUID `json:"event_id"`
	CategoryID   uuid.UUID `json:"category_id"`
	Qty          int32     `json:"qty"`
	UnitPriceIDR int64     `json:"unit_price_idr"`
}

type saleKey struct{ eventID, categoryID uuid.UUID }

type sale struct{ tickets, revenue int64 }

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
	case d.MessageID == "" || env.ID != d.MessageID:
		return paidEvent{}, fmt.Errorf("%w: envelope id %q is not the message id %q", ErrInvalidMessage, env.ID, d.MessageID)
	case env.Type != eventOrderPaid:
		return paidEvent{}, fmt.Errorf("%w: type %q", ErrInvalidMessage, env.Type)
	}
	var ev paidEvent
	if err := json.Unmarshal(env.Payload, &ev); err != nil {
		return paidEvent{}, fmt.Errorf("%w: payload: %v", ErrInvalidMessage, err)
	}
	if ev.Version != paidEventVersion || ev.OrderID == uuid.Nil || len(ev.Items) == 0 {
		return paidEvent{}, fmt.Errorf("%w: version %d, order %s, %d items", ErrInvalidMessage, ev.Version, ev.OrderID, len(ev.Items))
	}
	for _, it := range ev.Items {
		if it.EventID == uuid.Nil || it.CategoryID == uuid.Nil || it.Qty < 1 || it.Qty > maxItemQty ||
			it.UnitPriceIDR < 0 || it.UnitPriceIDR > math.MaxInt64/maxItemQty {
			return paidEvent{}, fmt.Errorf("%w: invalid item", ErrInvalidMessage)
		}
	}
	return ev, nil
}

// sales sums an order's items per event and category; the order counts once in each.
func (e paidEvent) sales() map[saleKey]sale {
	out := make(map[saleKey]sale, len(e.Items))
	for _, it := range e.Items {
		k := saleKey{it.EventID, it.CategoryID}
		s := out[k]
		s.tickets += int64(it.Qty)
		s.revenue += int64(it.Qty) * it.UnitPriceIDR
		out[k] = s
	}
	return out
}

// Reporter is the order.paid.report consumer.
type Reporter struct {
	db  DB
	log *slog.Logger
}

// NewReporter returns a Reporter.
func NewReporter(db DB, log *slog.Logger) *Reporter {
	if log == nil {
		log = slog.Default()
	}
	return &Reporter{db: db, log: log}
}

// Handle adds one paid order to sales_summary (an mq.Handler). The processed_messages row and the increments
// commit together, so a redelivered message adds nothing.
func (r *Reporter) Handle(ctx context.Context, d mq.Delivery) error {
	ev, err := decodePaid(d)
	if err != nil {
		return err
	}
	added := false
	err = postgres.WithTx(ctx, r.db, func(tx pgx.Tx) error {
		q := reportdb.New(tx)
		fresh, err := q.MarkMessageProcessed(ctx, reportdb.MarkMessageProcessedParams{Consumer: Consumer, MessageID: d.MessageID})
		if err != nil {
			return fmt.Errorf("record message: %w", err)
		}
		if fresh == 0 {
			return nil
		}
		for k, s := range ev.sales() {
			if err := q.AddSale(ctx, reportdb.AddSaleParams{
				EventID: k.eventID, CategoryID: k.categoryID, TicketsSold: s.tickets, RevenueIdr: s.revenue, OrdersCount: 1,
			}); err != nil {
				return fmt.Errorf("add sale: %w", err)
			}
		}
		added = true
		return nil
	})
	if err != nil {
		return err
	}
	if added {
		r.log.Info("sale added to summary", slog.String("order_id", ev.OrderID.String()), slog.String("message_id", d.MessageID))
	}
	return nil
}
