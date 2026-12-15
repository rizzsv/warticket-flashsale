package order

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	orderdb "github.com/rizzsv/warticket-flashsale/internal/order/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

var (
	// ErrNotFound indicates the requested order does not exist.
	ErrNotFound = errors.New("order not found")
	// ErrDuplicateReservation indicates an order already exists for the reservation.
	ErrDuplicateReservation = errors.New("order already exists for this reservation")
)

// Order represents a persisted order record (full checkout flow implemented in W3).
type Order struct {
	ID            uuid.UUID
	UserID        uuid.UUID
	ReservationID uuid.UUID
	TotalIDR      int64
	Status        string
	PaymentRef    *string
	Version       int32
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Item represents a line item within an order.
type Item struct {
	ID           uuid.UUID
	OrderID      uuid.UUID
	CategoryID   uuid.UUID
	Qty          int32
	UnitPriceIDR int64
}

// CreateOrderInput holds parameters required to insert an order.
type CreateOrderInput struct {
	ID            uuid.UUID
	UserID        uuid.UUID
	ReservationID uuid.UUID
	TotalIDR      int64
}

// CreateOrderItemInput holds parameters required to insert an order item.
type CreateOrderItemInput struct {
	ID           uuid.UUID
	OrderID      uuid.UUID
	CategoryID   uuid.UUID
	Qty          int32
	UnitPriceIDR int64
}

// Repository defines order persistence operations.
type Repository interface {
	CreateOrder(ctx context.Context, in CreateOrderInput) (Order, error)
	CreateOrderItem(ctx context.Context, in CreateOrderItemInput) (Item, error)
	GetOrderByID(ctx context.Context, id uuid.UUID) (Order, error)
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

// CreateOrder inserts a new PENDING_PAYMENT order.
func (r *PostgresRepository) CreateOrder(ctx context.Context, in CreateOrderInput) (Order, error) {
	row, err := r.q.CreateOrder(ctx, orderdb.CreateOrderParams{
		ID:            in.ID,
		UserID:        in.UserID,
		ReservationID: in.ReservationID,
		TotalIdr:      in.TotalIDR,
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
		Status:        row.Status,
		PaymentRef:    paymentRef,
		Version:       row.Version,
		CreatedAt:     row.CreatedAt,
		UpdatedAt:     row.UpdatedAt,
	}
}
