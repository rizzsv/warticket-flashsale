package order

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	orderdb "github.com/rizzsv/warticket-flashsale/internal/order/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

// Status is the lifecycle state of an order.
type Status string

const (
	// StatusPendingPayment means the order waits for a payment webhook until PayBefore.
	StatusPendingPayment Status = "PENDING_PAYMENT"
	// StatusPaid means a verified payment webhook settled the order.
	StatusPaid Status = "PAID"
	// StatusFailed means the gateway reported a failed payment.
	StatusFailed Status = "FAILED"
	// StatusExpired means PayBefore passed without payment and the stock was returned.
	StatusExpired Status = "EXPIRED"
)

var (
	// ErrNotFound indicates the requested order (or reservation, for checkout lookups) does not exist.
	ErrNotFound = errors.New("order not found")
	// ErrDuplicateReservation indicates an order already exists for the reservation.
	ErrDuplicateReservation = errors.New("order already exists for this reservation")
	// ErrNotPending indicates the order is no longer PENDING_PAYMENT (or holds another payment_ref).
	ErrNotPending = errors.New("order is not pending payment")
)

// Order represents a persisted order record.
type Order struct {
	ID            uuid.UUID
	UserID        uuid.UUID
	ReservationID uuid.UUID
	TotalIDR      int64
	Status        Status
	PaymentRef    *string
	Version       int32
	PayBefore     time.Time
	CheckoutKey   string
	// PaidAt is when the gateway confirmed payment (PAID or PAID_AFTER_EXPIRY); nil otherwise.
	PaidAt    *time.Time
	CreatedAt time.Time
	UpdatedAt time.Time
}

// Item represents a line item within an order.
type Item struct {
	ID           uuid.UUID
	OrderID      uuid.UUID
	CategoryID   uuid.UUID
	Qty          int32
	UnitPriceIDR int64
}

// LockedReservation is the reservation row as seen by checkout while it holds a FOR UPDATE lock.
type LockedReservation struct {
	ID         uuid.UUID
	UserID     uuid.UUID
	EventID    uuid.UUID
	CategoryID uuid.UUID
	Qty        int32
	Status     string
	ExpiresAt  time.Time
}

// CategoryPricing is the authoritative price and quota of a ticket category.
type CategoryPricing struct {
	ID       uuid.UUID
	PriceIDR int64
	Quota    int32
}

// ExpiredOrder is a PENDING_PAYMENT order past its deadline, locked by the expiry sweeper.
type ExpiredOrder struct {
	ID            uuid.UUID
	ReservationID uuid.UUID
	CategoryID    uuid.UUID
	Qty           int32
	Quota         int32
}

// CreateOrderInput holds parameters required to insert an order.
type CreateOrderInput struct {
	ID            uuid.UUID
	UserID        uuid.UUID
	ReservationID uuid.UUID
	TotalIDR      int64
	PayBefore     time.Time
	CheckoutKey   string
}

// CreateOrderItemInput holds parameters required to insert an order item.
type CreateOrderItemInput struct {
	ID           uuid.UUID
	OrderID      uuid.UUID
	CategoryID   uuid.UUID
	Qty          int32
	UnitPriceIDR int64
}

// Repository defines order persistence operations, including the reservation and category reads
// that make up the checkout unit of work (they must run on the same transaction).
type Repository interface {
	CreateOrder(ctx context.Context, in CreateOrderInput) (Order, error)
	CreateOrderItem(ctx context.Context, in CreateOrderItemInput) (Item, error)
	GetOrderByID(ctx context.Context, id uuid.UUID) (Order, error)
	GetOrderByReservationID(ctx context.Context, reservationID uuid.UUID) (Order, error)
	SetPaymentRef(ctx context.Context, orderID uuid.UUID, paymentRef string) (Order, error)
	LockReservationForCheckout(ctx context.Context, reservationID, userID uuid.UUID) (LockedReservation, error)
	MarkReservationConverted(ctx context.Context, reservationID uuid.UUID) (bool, error)
	GetCategoryPricing(ctx context.Context, categoryID uuid.UUID) (CategoryPricing, error)
	ListExpiredPendingForUpdate(ctx context.Context, now time.Time, limit int32) ([]ExpiredOrder, error)
	MarkExpired(ctx context.Context, orderID uuid.UUID) (bool, error)
	// LoadOrderSnapshot reads the order as event payloads describe it (W4-02).
	LoadOrderSnapshot(ctx context.Context, orderID uuid.UUID) (Snapshot, error)
	WithTx(tx pgx.Tx) Repository
}

// PostgresRepository implements Repository using sqlc-generated pgx queries.
type PostgresRepository struct {
	q *orderdb.Queries
}

// NewPostgresRepository constructs a PostgresRepository backed by DBTX.
func NewPostgresRepository(db orderdb.DBTX) *PostgresRepository {
	return &PostgresRepository{q: orderdb.New(db)}
}

// WithTx returns a Repository bound to tx.
func (r *PostgresRepository) WithTx(tx pgx.Tx) Repository {
	return &PostgresRepository{q: r.q.WithTx(tx)}
}

// CreateOrder inserts a new PENDING_PAYMENT order. A second order for the same reservation
// violates orders.reservation_id UNIQUE and is reported as ErrDuplicateReservation.
func (r *PostgresRepository) CreateOrder(ctx context.Context, in CreateOrderInput) (Order, error) {
	row, err := r.q.CreateOrder(ctx, orderdb.CreateOrderParams{
		ID:            in.ID,
		UserID:        in.UserID,
		ReservationID: in.ReservationID,
		TotalIdr:      in.TotalIDR,
		PayBefore:     in.PayBefore.UTC(),
		CheckoutKey:   pgtype.Text{String: in.CheckoutKey, Valid: in.CheckoutKey != ""},
	})
	if err != nil {
		if postgres.IsUniqueViolation(err) {
			return Order{}, ErrDuplicateReservation
		}
		return Order{}, fmt.Errorf("create order: %w", err)
	}
	return mapOrder(row), nil
}

// CreateOrderItem inserts an order line item.
func (r *PostgresRepository) CreateOrderItem(ctx context.Context, in CreateOrderItemInput) (Item, error) {
	row, err := r.q.CreateOrderItem(ctx, orderdb.CreateOrderItemParams{
		ID:           in.ID,
		OrderID:      in.OrderID,
		CategoryID:   in.CategoryID,
		Qty:          in.Qty,
		UnitPriceIdr: in.UnitPriceIDR,
	})
	if err != nil {
		return Item{}, fmt.Errorf("create order item: %w", err)
	}
	return Item{
		ID:           row.ID,
		OrderID:      row.OrderID,
		CategoryID:   row.CategoryID,
		Qty:          row.Qty,
		UnitPriceIDR: row.UnitPriceIdr,
	}, nil
}

// GetOrderByID fetches an order by UUID.
func (r *PostgresRepository) GetOrderByID(ctx context.Context, id uuid.UUID) (Order, error) {
	row, err := r.q.GetOrderByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, ErrNotFound
		}
		return Order{}, fmt.Errorf("get order by id: %w", err)
	}
	return mapOrder(row), nil
}

// GetOrderByReservationID fetches the (single) order created from a reservation.
func (r *PostgresRepository) GetOrderByReservationID(ctx context.Context, reservationID uuid.UUID) (Order, error) {
	row, err := r.q.GetOrderByReservationID(ctx, reservationID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, ErrNotFound
		}
		return Order{}, fmt.Errorf("get order by reservation id: %w", err)
	}
	return mapOrder(row), nil
}

// SetPaymentRef stores the gateway payment reference on a PENDING_PAYMENT order. It is idempotent for
// the same reference and returns ErrNotPending if the order moved on or already holds another reference.
func (r *PostgresRepository) SetPaymentRef(ctx context.Context, orderID uuid.UUID, paymentRef string) (Order, error) {
	row, err := r.q.SetOrderPaymentRef(ctx, orderdb.SetOrderPaymentRefParams{
		ID:         orderID,
		PaymentRef: pgtype.Text{String: paymentRef, Valid: true},
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Order{}, ErrNotPending
		}
		if postgres.IsUniqueViolation(err) {
			return Order{}, fmt.Errorf("payment_ref already used by another order: %w", err)
		}
		return Order{}, fmt.Errorf("set order payment ref: %w", err)
	}
	return mapOrder(row), nil
}

// LockReservationForCheckout locks the reservation row (SELECT ... FOR UPDATE) only if it belongs to
// userID. Missing and foreign reservations both return ErrNotFound.
func (r *PostgresRepository) LockReservationForCheckout(ctx context.Context, reservationID, userID uuid.UUID) (LockedReservation, error) {
	row, err := r.q.LockReservationForCheckout(ctx, orderdb.LockReservationForCheckoutParams{
		ID:     reservationID,
		UserID: userID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return LockedReservation{}, ErrNotFound
		}
		return LockedReservation{}, fmt.Errorf("lock reservation for checkout: %w", err)
	}
	return LockedReservation{
		ID:         row.ID,
		UserID:     row.UserID,
		EventID:    row.EventID,
		CategoryID: row.CategoryID,
		Qty:        row.Qty,
		Status:     row.Status,
		ExpiresAt:  row.ExpiresAt,
	}, nil
}

// MarkReservationConverted moves a HELD reservation to CONVERTED and reports whether a row changed.
func (r *PostgresRepository) MarkReservationConverted(ctx context.Context, reservationID uuid.UUID) (bool, error) {
	n, err := r.q.MarkReservationConverted(ctx, reservationID)
	if err != nil {
		return false, fmt.Errorf("mark reservation converted: %w", err)
	}
	return n == 1, nil
}

// GetCategoryPricing reads the authoritative unit price and quota of a ticket category.
func (r *PostgresRepository) GetCategoryPricing(ctx context.Context, categoryID uuid.UUID) (CategoryPricing, error) {
	row, err := r.q.GetCategoryPricing(ctx, categoryID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CategoryPricing{}, ErrNotFound
		}
		return CategoryPricing{}, fmt.Errorf("get category pricing: %w", err)
	}
	return CategoryPricing{ID: row.ID, PriceIDR: row.PriceIdr, Quota: row.Quota}, nil
}

// ListExpiredPendingForUpdate claims up to limit PENDING_PAYMENT orders whose pay_before is before now,
// locked with FOR UPDATE SKIP LOCKED so parallel sweepers and webhooks never process the same row.
func (r *PostgresRepository) ListExpiredPendingForUpdate(ctx context.Context, now time.Time, limit int32) ([]ExpiredOrder, error) {
	rows, err := r.q.ListExpiredPendingOrdersForUpdate(ctx, orderdb.ListExpiredPendingOrdersForUpdateParams{
		Now:        now.UTC(),
		BatchLimit: limit,
	})
	if err != nil {
		return nil, fmt.Errorf("list expired pending orders for update: %w", err)
	}
	out := make([]ExpiredOrder, 0, len(rows))
	for _, row := range rows {
		out = append(out, ExpiredOrder{
			ID:            row.ID,
			ReservationID: row.ReservationID,
			CategoryID:    row.CategoryID,
			Qty:           row.Qty,
			Quota:         row.Quota,
		})
	}
	return out, nil
}

// MarkExpired moves a PENDING_PAYMENT order to EXPIRED and reports whether a row changed.
func (r *PostgresRepository) MarkExpired(ctx context.Context, orderID uuid.UUID) (bool, error) {
	n, err := r.q.MarkOrderExpired(ctx, orderID)
	if err != nil {
		return false, fmt.Errorf("mark order expired: %w", err)
	}
	return n == 1, nil
}

// LoadOrderSnapshot reads the order, its buyer's email and its items.
func (r *PostgresRepository) LoadOrderSnapshot(ctx context.Context, orderID uuid.UUID) (Snapshot, error) {
	return loadOrderSnapshot(ctx, r.q, orderID)
}

func mapOrder(row orderdb.Order) Order {
	var paymentRef *string
	if row.PaymentRef.Valid {
		v := row.PaymentRef.String
		paymentRef = &v
	}
	return Order{
		ID:            row.ID,
		UserID:        row.UserID,
		ReservationID: row.ReservationID,
		TotalIDR:      row.TotalIdr,
		Status:        Status(row.Status),
		PaymentRef:    paymentRef,
		Version:       row.Version,
		PayBefore:     row.PayBefore,
		CheckoutKey:   row.CheckoutKey.String,
		PaidAt:        timePtr(row.PaidAt),
		CreatedAt:     row.CreatedAt,
		UpdatedAt:     row.UpdatedAt,
	}
}

func timePtr(t pgtype.Timestamptz) *time.Time {
	if !t.Valid {
		return nil
	}
	v := t.Time.UTC()
	return &v
}
