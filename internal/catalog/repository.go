package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	catalogdb "github.com/rizzsv/warticket-flashsale/internal/catalog/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

var (
	// ErrNotFound indicates the requested event or ticket category does not exist.
	ErrNotFound = errors.New("catalog resource not found")
	// ErrCategoryNameTaken indicates a category with the same name already exists for an event.
	ErrCategoryNameTaken = errors.New("ticket category name already exists for this event")
	// ErrInsufficientQuota indicates IncrementSold could not proceed because sold + qty > quota.
	ErrInsufficientQuota = errors.New("insufficient ticket category quota")
)

// Event represents a ticketed event in the catalog domain.
type Event struct {
	ID           uuid.UUID
	Name         string
	Venue        string
	StartsAt     time.Time
	SaleStartsAt time.Time
	SaleEndsAt   time.Time
	Status       string
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// TicketCategory represents a purchasable ticket tier under an event.
type TicketCategory struct {
	ID        uuid.UUID
	EventID   uuid.UUID
	Name      string
	PriceIDR  int64
	Quota     int32
	Sold      int32
	CreatedAt time.Time
	UpdatedAt time.Time
}

// EventCursor identifies the last seen event for stable keyset pagination.
type EventCursor struct {
	SaleStartsAt time.Time
	ID           uuid.UUID
}

// CreateEventInput holds fields required to persist a new event.
type CreateEventInput struct {
	ID           uuid.UUID
	Name         string
	Venue        string
	StartsAt     time.Time
	SaleStartsAt time.Time
	SaleEndsAt   time.Time
	Status       string
}

// CreateCategoryInput holds fields required to persist a ticket category.
type CreateCategoryInput struct {
	ID       uuid.UUID
	EventID  uuid.UUID
	Name     string
	PriceIDR int64
	Quota    int32
}

// Repository defines persistence operations for the catalog domain.
type Repository interface {
	ListActiveEvents(ctx context.Context, cursor *EventCursor, limit int32) ([]Event, error)
	GetEventByID(ctx context.Context, id uuid.UUID) (Event, error)
	ListCategoriesByEventID(ctx context.Context, eventID uuid.UUID) ([]TicketCategory, error)
	ListAllPublishedCategories(ctx context.Context) ([]TicketCategory, error)
	GetCategoryByID(ctx context.Context, id uuid.UUID) (TicketCategory, error)
	GetCategoryForUpdate(ctx context.Context, id uuid.UUID) (TicketCategory, error)
	CreateEvent(ctx context.Context, in CreateEventInput) (Event, error)
	CreateTicketCategory(ctx context.Context, in CreateCategoryInput) (TicketCategory, error)
	IncrementSold(ctx context.Context, categoryID uuid.UUID, qty int32) (TicketCategory, error)
	WithTx(tx pgx.Tx) Repository
}

// PostgresRepository implements Repository using sqlc-generated pgx queries.
type PostgresRepository struct {
	q *catalogdb.Queries
}

// NewPostgresRepository constructs a PostgresRepository backed by a pool or transaction (DBTX).
func NewPostgresRepository(db catalogdb.DBTX) *PostgresRepository {
	return &PostgresRepository{q: catalogdb.New(db)}
}

// WithTx returns a Repository bound to the provided pgx.Tx.
func (r *PostgresRepository) WithTx(tx pgx.Tx) Repository {
	return &PostgresRepository{q: r.q.WithTx(tx)}
}

// ListActiveEvents returns active/upcoming published events using keyset pagination.
func (r *PostgresRepository) ListActiveEvents(ctx context.Context, cursor *EventCursor, limit int32) ([]Event, error) {
	var (
		rows []catalogdb.Event
		err  error
	)
	if cursor == nil {
		rows, err = r.q.ListActiveEventsFirstPage(ctx, limit)
	} else {
		rows, err = r.q.ListActiveEventsAfterCursor(ctx, catalogdb.ListActiveEventsAfterCursorParams{
			CursorSaleStartsAt: cursor.SaleStartsAt,
			CursorID:           cursor.ID,
			PageLimit:          limit,
		})
	}
	if err != nil {
		return nil, fmt.Errorf("list active events: %w", err)
	}

	events := make([]Event, 0, len(rows))
	for _, row := range rows {
		events = append(events, mapEvent(row))
	}
	return events, nil
}

// GetEventByID fetches a single event by UUID.
func (r *PostgresRepository) GetEventByID(ctx context.Context, id uuid.UUID) (Event, error) {
	row, err := r.q.GetEventByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Event{}, ErrNotFound
		}
		return Event{}, fmt.Errorf("get event by id: %w", err)
	}
	return mapEvent(row), nil
}

// ListCategoriesByEventID returns all categories belonging to an event.
func (r *PostgresRepository) ListCategoriesByEventID(ctx context.Context, eventID uuid.UUID) ([]TicketCategory, error) {
	rows, err := r.q.ListCategoriesByEventID(ctx, eventID)
	if err != nil {
		return nil, fmt.Errorf("list categories by event id: %w", err)
	}
	return mapCategories(rows), nil
}

// ListAllPublishedCategories returns all categories for active/upcoming published events.
func (r *PostgresRepository) ListAllPublishedCategories(ctx context.Context) ([]TicketCategory, error) {
	rows, err := r.q.ListAllPublishedCategories(ctx)
	if err != nil {
		return nil, fmt.Errorf("list published categories: %w", err)
	}
	return mapCategories(rows), nil
}

// GetCategoryByID fetches a single ticket category by UUID.
func (r *PostgresRepository) GetCategoryByID(ctx context.Context, id uuid.UUID) (TicketCategory, error) {
	row, err := r.q.GetCategoryByID(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return TicketCategory{}, ErrNotFound
		}
		return TicketCategory{}, fmt.Errorf("get category by id: %w", err)
	}
	return mapCategory(row), nil
}

// GetCategoryForUpdate locks and fetches a ticket category row inside an active transaction.
func (r *PostgresRepository) GetCategoryForUpdate(ctx context.Context, id uuid.UUID) (TicketCategory, error) {
	row, err := r.q.GetCategoryForUpdate(ctx, id)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return TicketCategory{}, ErrNotFound
		}
		return TicketCategory{}, fmt.Errorf("get category for update: %w", err)
	}
	return mapCategory(row), nil
}

// CreateEvent inserts a new event row.
func (r *PostgresRepository) CreateEvent(ctx context.Context, in CreateEventInput) (Event, error) {
	row, err := r.q.CreateEvent(ctx, catalogdb.CreateEventParams{
		ID:           in.ID,
		Name:         in.Name,
		Venue:        in.Venue,
		StartsAt:     in.StartsAt,
		SaleStartsAt: in.SaleStartsAt,
		SaleEndsAt:   in.SaleEndsAt,
		Status:       in.Status,
	})
	if err != nil {
		return Event{}, fmt.Errorf("create event: %w", err)
	}
	return mapEvent(row), nil
}

// CreateTicketCategory inserts a new ticket category row.
func (r *PostgresRepository) CreateTicketCategory(ctx context.Context, in CreateCategoryInput) (TicketCategory, error) {
	row, err := r.q.CreateTicketCategory(ctx, catalogdb.CreateTicketCategoryParams{
		ID:       in.ID,
		EventID:  in.EventID,
		Name:     in.Name,
		PriceIdr: in.PriceIDR,
		Quota:    in.Quota,
	})
	if err != nil {
		if postgres.IsUniqueViolation(err) {
			return TicketCategory{}, ErrCategoryNameTaken
		}
		return TicketCategory{}, fmt.Errorf("create ticket category: %w", err)
	}
	return mapCategory(row), nil
}

// IncrementSold atomically increases sold count while enforcing sold + qty <= quota.
func (r *PostgresRepository) IncrementSold(ctx context.Context, categoryID uuid.UUID, qty int32) (TicketCategory, error) {
	row, err := r.q.IncrementSold(ctx, catalogdb.IncrementSoldParams{
		ID:   categoryID,
		Sold: qty,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) || postgres.IsCheckViolation(err) {
			return TicketCategory{}, ErrInsufficientQuota
		}
		return TicketCategory{}, fmt.Errorf("increment sold: %w", err)
	}
	return mapCategory(row), nil
}

func mapEvent(row catalogdb.Event) Event {
	return Event{
		ID:           row.ID,
		Name:         row.Name,
		Venue:        row.Venue,
		StartsAt:     row.StartsAt,
		SaleStartsAt: row.SaleStartsAt,
		SaleEndsAt:   row.SaleEndsAt,
		Status:       row.Status,
		CreatedAt:    row.CreatedAt,
		UpdatedAt:    row.UpdatedAt,
	}
}

func mapCategory(row catalogdb.TicketCategory) TicketCategory {
	return TicketCategory{
		ID:        row.ID,
		EventID:   row.EventID,
		Name:      row.Name,
		PriceIDR:  row.PriceIdr,
		Quota:     row.Quota,
		Sold:      row.Sold,
		CreatedAt: row.CreatedAt,
		UpdatedAt: row.UpdatedAt,
	}
}

func mapCategories(rows []catalogdb.TicketCategory) []TicketCategory {
	out := make([]TicketCategory, 0, len(rows))
	for _, row := range rows {
		out = append(out, mapCategory(row))
	}
	return out
}
