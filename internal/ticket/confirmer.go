package ticket

import (
	"context"
	"errors"
	"fmt"
	"log/slog"

	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	ticketdb "github.com/rizzsv/warticket-flashsale/internal/ticket/db"
)

// Confirmer is the order.paid.confirm consumer: it records orders.confirmed_at (decision C1: a timestamp,
// not a new status) once per order, however often the message arrives.
type Confirmer struct {
	db  DB
	log *slog.Logger
}

// NewConfirmer returns a Confirmer.
func NewConfirmer(db DB, log *slog.Logger) *Confirmer {
	if log == nil {
		log = slog.Default()
	}
	return &Confirmer{db: db, log: log}
}

// Handle processes one order.paid delivery (an mq.Handler).
func (c *Confirmer) Handle(ctx context.Context, d mq.Delivery) error {
	ev, err := decodePaid(d)
	if err != nil {
		return err
	}
	confirmed := false
	err = postgres.WithTx(ctx, c.db, func(tx pgx.Tx) error {
		q := ticketdb.New(tx)
		fresh, err := q.MarkMessageProcessed(ctx, ticketdb.MarkMessageProcessedParams{Consumer: ConsumerConfirm, MessageID: d.MessageID})
		if err != nil {
			return fmt.Errorf("record message: %w", err)
		}
		if fresh == 0 {
			return nil
		}
		n, err := q.ConfirmPaidOrder(ctx, ev.OrderID)
		if err != nil {
			return fmt.Errorf("confirm order: %w", err)
		}
		if n == 1 {
			confirmed = true
			return nil
		}
		o, err := q.GetOrderForTickets(ctx, ev.OrderID)
		switch {
		case errors.Is(err, pgx.ErrNoRows):
			return fmt.Errorf("%w: order %s not found", ErrOrderNotPaid, ev.OrderID)
		case err != nil:
			return fmt.Errorf("load order: %w", err)
		case o.Status == statusPaid && o.ConfirmedAt.Valid:
			return nil // confirmed by an earlier message
		default:
			return fmt.Errorf("%w: order %s is %s", ErrOrderNotPaid, ev.OrderID, o.Status)
		}
	})
	if err != nil {
		return err
	}
	if confirmed {
		c.log.Info("order confirmed", slog.String("order_id", ev.OrderID.String()), slog.String("message_id", d.MessageID))
	}
	return nil
}
