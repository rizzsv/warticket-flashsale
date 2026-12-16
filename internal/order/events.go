package order

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	orderdb "github.com/rizzsv/warticket-flashsale/internal/order/db"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
)

// Order events (W4-02). Each is written to the outbox in the same transaction as the order change it
// announces, at most once per order (enforced by uq_outbox_events_order_event). Schemas: docs/events.md.
const (
	// EventVersion is the payload schema version of every order event.
	EventVersion = 1
	// AggregateOrder is outbox_events.aggregate_type for order events; aggregate_id is the order ID.
	AggregateOrder = "order"

	// EventOrderCreated: checkout turned a reservation into a PENDING_PAYMENT order.
	EventOrderCreated = "order.created"
	// EventOrderPaid: PENDING_PAYMENT → PAID. Consumers issue tickets, confirm the order and update reports.
	EventOrderPaid = "order.paid"
	// EventOrderFailed: PENDING_PAYMENT → FAILED after a failed payment; the stock goes back on sale.
	EventOrderFailed = "order.failed"
	// EventOrderExpired: PENDING_PAYMENT → EXPIRED after pay_before; the stock goes back on sale.
	EventOrderExpired = "order.expired"
)

// EventItem is one order line in an event payload. Names are filled in every event except order.created,
// which is built inside the checkout transaction from data already in hand.
type EventItem struct {
	EventID      uuid.UUID `json:"event_id"`
	EventName    string    `json:"event_name,omitempty"`
	CategoryID   uuid.UUID `json:"category_id"`
	CategoryName string    `json:"category_name,omitempty"`
	Qty          int32     `json:"qty"`
	UnitPriceIDR int64     `json:"unit_price_idr"`
}

// CreatedEvent is the payload of order.created.
type CreatedEvent struct {
	Version       int         `json:"version"`
	OrderID       uuid.UUID   `json:"order_id"`
	UserID        uuid.UUID   `json:"user_id"`
	ReservationID uuid.UUID   `json:"reservation_id"`
	Items         []EventItem `json:"items"`
	AmountIDR     int64       `json:"amount"`
	PayBefore     time.Time   `json:"pay_before"`
}

// PaidEvent is the payload of order.paid. It carries everything the ticket, confirmation and report
// consumers need, including the buyer's email, so they never query the order tables.
type PaidEvent struct {
	Version    int         `json:"version"`
	OrderID    uuid.UUID   `json:"order_id"`
	UserID     uuid.UUID   `json:"user_id"`
	UserEmail  string      `json:"user_email"`
	Items      []EventItem `json:"items"`
	AmountIDR  int64       `json:"amount"`
	PaymentRef string      `json:"payment_ref"`
	PaidAt     time.Time   `json:"paid_at"`
}

// FailedEvent is the payload of order.failed.
type FailedEvent struct {
	Version       int         `json:"version"`
	OrderID       uuid.UUID   `json:"order_id"`
	UserID        uuid.UUID   `json:"user_id"`
	ReservationID uuid.UUID   `json:"reservation_id"`
	Items         []EventItem `json:"items"`
	AmountIDR     int64       `json:"amount"`
	PaymentRef    string      `json:"payment_ref"`
}

// ExpiredEvent is the payload of order.expired.
type ExpiredEvent struct {
	Version       int         `json:"version"`
	OrderID       uuid.UUID   `json:"order_id"`
	UserID        uuid.UUID   `json:"user_id"`
	ReservationID uuid.UUID   `json:"reservation_id"`
	Items         []EventItem `json:"items"`
	AmountIDR     int64       `json:"amount"`
	PayBefore     time.Time   `json:"pay_before"`
}

// Snapshot is an order as event payloads describe it, read on the transaction that changed it.
type Snapshot struct {
	OrderID       uuid.UUID
	UserID        uuid.UUID
	UserEmail     string
	ReservationID uuid.UUID
	Status        Status
	TotalIDR      int64
	PaymentRef    *string
	PayBefore     time.Time
	PaidAt        *time.Time
	Items         []EventItem
}

func orderEvent(orderID uuid.UUID, eventType string, payload any) outbox.Event {
	return outbox.Event{ID: uuid.New(), AggregateType: AggregateOrder, AggregateID: orderID, Type: eventType, Payload: payload}
}

func newOrderCreatedEvent(o Order, resv LockedReservation, unitPrice int64) outbox.Event {
	return orderEvent(o.ID, EventOrderCreated, CreatedEvent{
		Version: EventVersion, OrderID: o.ID, UserID: o.UserID, ReservationID: o.ReservationID,
		Items: []EventItem{{
			EventID: resv.EventID, CategoryID: resv.CategoryID, Qty: resv.Qty, UnitPriceIDR: unitPrice,
		}},
		AmountIDR: o.TotalIDR, PayBefore: o.PayBefore.UTC(),
	})
}

func newOrderPaidEvent(s Snapshot) (outbox.Event, error) {
	if s.Status != StatusPaid || s.PaymentRef == nil || s.PaidAt == nil {
		return outbox.Event{}, fmt.Errorf("order %s is not paid: status=%s", s.OrderID, s.Status)
	}
	return orderEvent(s.OrderID, EventOrderPaid, PaidEvent{
		Version: EventVersion, OrderID: s.OrderID, UserID: s.UserID, UserEmail: s.UserEmail, Items: s.Items,
		AmountIDR: s.TotalIDR, PaymentRef: *s.PaymentRef, PaidAt: s.PaidAt.UTC(),
	}), nil
}

func newOrderFailedEvent(s Snapshot) (outbox.Event, error) {
	if s.Status != StatusFailed {
		return outbox.Event{}, fmt.Errorf("order %s is not failed: status=%s", s.OrderID, s.Status)
	}
	ref := ""
	if s.PaymentRef != nil {
		ref = *s.PaymentRef
	}
	return orderEvent(s.OrderID, EventOrderFailed, FailedEvent{
		Version: EventVersion, OrderID: s.OrderID, UserID: s.UserID, ReservationID: s.ReservationID,
		Items: s.Items, AmountIDR: s.TotalIDR, PaymentRef: ref,
	}), nil
}

func newOrderExpiredEvent(s Snapshot) (outbox.Event, error) {
	if s.Status != StatusExpired {
		return outbox.Event{}, fmt.Errorf("order %s is not expired: status=%s", s.OrderID, s.Status)
	}
	return orderEvent(s.OrderID, EventOrderExpired, ExpiredEvent{
		Version: EventVersion, OrderID: s.OrderID, UserID: s.UserID, ReservationID: s.ReservationID,
		Items: s.Items, AmountIDR: s.TotalIDR, PayBefore: s.PayBefore.UTC(),
	}), nil
}

// writeSnapshotEvent loads the order on tx and writes the event build makes of it.
func writeSnapshotEvent(
	ctx context.Context,
	tx pgx.Tx,
	write outbox.Writer,
	load func(context.Context, uuid.UUID) (Snapshot, error),
	orderID uuid.UUID,
	build func(Snapshot) (outbox.Event, error),
) error {
	snap, err := load(ctx, orderID)
	if err != nil {
		return fmt.Errorf("load order %s for event: %w", orderID, err)
	}
	ev, err := build(snap)
	if err != nil {
		return err
	}
	return write(ctx, tx, ev)
}

// loadOrderSnapshot reads an order, its buyer's email and its items.
func loadOrderSnapshot(ctx context.Context, q *orderdb.Queries, orderID uuid.UUID) (Snapshot, error) {
	h, err := q.GetOrderEventHeader(ctx, orderID)
	if err != nil {
		return Snapshot{}, fmt.Errorf("get order event header: %w", err)
	}
	rows, err := q.ListOrderEventItems(ctx, orderID)
	if err != nil {
		return Snapshot{}, fmt.Errorf("list order event items: %w", err)
	}
	items := make([]EventItem, 0, len(rows))
	for _, r := range rows {
		items = append(items, EventItem{
			EventID: r.EventID, EventName: r.EventName, CategoryID: r.CategoryID, CategoryName: r.CategoryName,
			Qty: r.Qty, UnitPriceIDR: r.UnitPriceIdr,
		})
	}
	return Snapshot{
		OrderID: h.ID, UserID: h.UserID, UserEmail: h.UserEmail, ReservationID: h.ReservationID,
		Status: Status(h.Status), TotalIDR: h.TotalIdr, PaymentRef: textPtr(h.PaymentRef), PayBefore: h.PayBefore,
		PaidAt: timePtr(h.PaidAt), Items: items,
	}, nil
}
