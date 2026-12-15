package reservation

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	reservationdb "github.com/rizzsv/warticket-flashsale/internal/reservation/db"
)

// Status represents the lifecycle state of a ticket reservation.
type Status string

const (
	// StatusHeld indicates stock is currently reserved for the user until ExpiresAt.
	StatusHeld Status = "HELD"
	// StatusConverted indicates the reservation was converted into an order.
	StatusConverted Status = "CONVERTED"
	// StatusExpired indicates the reservation hold timed out and stock was released.
	StatusExpired Status = "EXPIRED"
	// StatusReleased indicates the user explicitly cancelled the reservation.
	StatusReleased Status = "RELEASED"
)

var (
	// ErrNotFound indicates the reservation does not exist or is not in the expected state.
	ErrNotFound = errors.New("reservation not found")
	// ErrAlreadyHeld indicates the user already has an active HELD reservation for the event.
	ErrAlreadyHeld = errors.New("user already has an active reservation for this event")
)

// Reservation represents a ticket hold record in the reservation domain.
type Reservation struct {
	ID         uuid.UUID
	UserID     uuid.UUID
	EventID    uuid.UUID
	CategoryID uuid.UUID
	Qty        int32
	Status     Status
	ExpiresAt  time.Time
	ReleasedAt *time.Time
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// CreateInput holds parameters required to create a HELD reservation.
type CreateInput struct {
	ID         uuid.UUID
	UserID     uuid.UUID
	EventID    uuid.UUID
	CategoryID uuid.UUID
	Qty        int32
	ExpiresAt  time.Time
}

// Repository defines persistence operations for the reservation domain.
type Repository interface {
	Create(ctx context.Context, in CreateInput) (Reservation, error)
	GetByID(ctx context.Context, id uuid.UUID) (Reservation, error)
	GetActiveByUserAndEvent(ctx context.Context, userID, eventID uuid.UUID) (Reservation, error)
	ReleaseByIDAndUser(ctx context.Context, id, userID uuid.UUID) (Reservation, error)
	ListExpiredForUpdate(ctx context.Context, now time.Time, limit int32) ([]Reservation, error)
	MarkExpired(ctx context.Context, id uuid.UUID) (Reservation, error)
	WithTx(tx pgx.Tx) Repository
}

// PostgresRepository implements Repository using sqlc-generated pgx queries.
type PostgresRepository struct {
	q *reservationdb.Queries
}

// NewPostgresRepository constructs a PostgresRepository backed by DBTX.
func NewPostgresRepository(db reservationdb.DBTX) *PostgresRepository {
	return &PostgresRepository{q: reservationdb.New(db)}
}

// WithTx returns a Repository bound to tx.
func (r *PostgresRepository) WithTx(tx pgx.Tx) Repository {
	return &PostgresRepository{q: r.q.WithTx(tx)}
}

// Create inserts a HELD reservation row, mapping partial unique violations to ErrAlreadyHeld.
func (r *PostgresRepository) Create(ctx context.Context, in CreateInput) (Reservation, error) {
	row, err := r.q.CreateReservation(ctx, reservationdb.CreateReservationParams{
		ID:         in.ID,
		UserID:     in.UserID,
		EventID:    in.EventID,
		CategoryID: in.CategoryID,
		Qty:        in.Qty,
		ExpiresAt:  in.ExpiresAt.UTC(),
	})
	if err != nil {
		if postgres.IsUniqueViolation(err) {
			return Reservation{}, ErrAlreadyHeld
		}
		return Reservation{}, fmt.Errorf("create reservation: %w", err)
	}
	return mapReservation(row), nil
}

// GetByID fetches a reservation by UUID.
func (r *PostgresRepository) GetByID(ctx context.Context, id uuid.UUID) (Reservation, error) {
	row, err := r.q.GetReservationByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, ErrNotFound
		}
		return Reservation{}, fmt.Errorf("get reservation by id: %w", err)
	}
	return mapReservation(row), nil
}

// GetActiveByUserAndEvent returns the active HELD reservation for a user and event if one exists.
func (r *PostgresRepository) GetActiveByUserAndEvent(ctx context.Context, userID, eventID uuid.UUID) (Reservation, error) {
	row, err := r.q.GetActiveReservationByUserAndEvent(ctx, reservationdb.GetActiveReservationByUserAndEventParams{
		UserID:  userID,
		EventID: eventID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, ErrNotFound
		}
		return Reservation{}, fmt.Errorf("get active reservation: %w", err)
	}
	return mapReservation(row), nil
}

// ReleaseByIDAndUser atomically transitions a HELD reservation owned by userID to RELEASED.
func (r *PostgresRepository) ReleaseByIDAndUser(ctx context.Context, id, userID uuid.UUID) (Reservation, error) {
	row, err := r.q.ReleaseReservationByIDAndUser(ctx, reservationdb.ReleaseReservationByIDAndUserParams{
		ID:     id,
		UserID: userID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, ErrNotFound
		}
		return Reservation{}, fmt.Errorf("release reservation: %w", err)
	}
	return mapReservation(row), nil
}

// ListExpiredForUpdate selects up to limit expired HELD reservations locked with FOR UPDATE SKIP LOCKED.
func (r *PostgresRepository) ListExpiredForUpdate(ctx context.Context, now time.Time, limit int32) ([]Reservation, error) {
	rows, err := r.q.ListExpiredReservationsForUpdate(ctx, reservationdb.ListExpiredReservationsForUpdateParams{
		ExpiresAt: now.UTC(),
		Limit:     limit,
	})
	if err != nil {
		return nil, fmt.Errorf("list expired reservations for update: %w", err)
	}
	out := make([]Reservation, 0, len(rows))
	for _, row := range rows {
		out = append(out, mapReservation(row))
	}
	return out, nil
}

// MarkExpired atomically transitions a HELD reservation to EXPIRED.
func (r *PostgresRepository) MarkExpired(ctx context.Context, id uuid.UUID) (Reservation, error) {
	row, err := r.q.MarkReservationExpired(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Reservation{}, ErrNotFound
		}
		return Reservation{}, fmt.Errorf("mark reservation expired: %w", err)
	}
	return mapReservation(row), nil
}

func mapReservation(row reservationdb.Reservation) Reservation {
	var releasedAt *time.Time
	if row.ReleasedAt.Valid {
		t := row.ReleasedAt.Time
		releasedAt = &t
	}
	return Reservation{
		ID:         row.ID,
		UserID:     row.UserID,
		EventID:    row.EventID,
		CategoryID: row.CategoryID,
		Qty:        row.Qty,
		Status:     Status(row.Status),
		ExpiresAt:  row.ExpiresAt,
		ReleasedAt: releasedAt,
		CreatedAt:  row.CreatedAt,
		UpdatedAt:  row.UpdatedAt,
	}
}
