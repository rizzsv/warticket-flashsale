package catalog

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"golang.org/x/sync/singleflight"

	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

const (
	defaultPageLimit int32 = 20
	maxPageLimit     int32 = 100
	defaultCacheTTL        = 3 * time.Second
	// eventLoadTimeout bounds a shared event load: it runs detached from the caller that started it (see
	// GetEventDetail), so it needs its own limit.
	eventLoadTimeout = 5 * time.Second
)

var (
	// ErrInvalidCursor indicates the pagination cursor token is malformed.
	ErrInvalidCursor = errors.New("invalid pagination cursor")
	// ErrInvalidInput indicates a domain validation failure on event creation or query parameters.
	ErrInvalidInput = errors.New("invalid catalog input")
)

// StockReader optionally supplies live remaining stock counts (e.g. from Redis after W1-06).
type StockReader interface {
	GetRemaining(ctx context.Context, categoryID uuid.UUID) (int32, bool, error)
}

// EventSummary is the list representation of an event.
type EventSummary struct {
	ID           uuid.UUID `json:"id"`
	Name         string    `json:"name"`
	Venue        string    `json:"venue"`
	StartsAt     time.Time `json:"starts_at"`
	SaleStartsAt time.Time `json:"sale_starts_at"`
	SaleEndsAt   time.Time `json:"sale_ends_at"`
	Status       string    `json:"status"`
}

// EventListPage holds a cursor-paginated slice of active/upcoming events.
type EventListPage struct {
	Events     []EventSummary `json:"events"`
	NextCursor string         `json:"next_cursor,omitempty"`
}

// CategoryDetail represents a ticket category along with its estimated remaining quota.
type CategoryDetail struct {
	ID        uuid.UUID `json:"id"`
	Name      string    `json:"name"`
	PriceIDR  int64     `json:"price_idr"`
	Quota     int32     `json:"quota"`
	Sold      int32     `json:"sold"`
	Remaining int32     `json:"remaining"`
}

// EventDetail represents full event metadata together with its ticket categories.
type EventDetail struct {
	EventSummary
	Categories []CategoryDetail `json:"categories"`
}

// CreateEventCategoryParams defines a category to create alongside an event.
type CreateEventCategoryParams struct {
	Name     string
	PriceIDR int64
	Quota    int32
}

// CreateEventParams defines inputs for creating a new event and its categories.
type CreateEventParams struct {
	Name         string
	Venue        string
	StartsAt     time.Time
	SaleStartsAt time.Time
	SaleEndsAt   time.Time
	Status       string
	Categories   []CreateEventCategoryParams
}

// Service implements catalog use cases using repository, transaction, and cache abstractions.
type Service struct {
	repo        Repository
	txPool      postgres.Beginner
	cache       EventCache
	stockReader StockReader
	cacheTTL    time.Duration
	log         *slog.Logger
	// loads collapses concurrent cache misses for one event into one database load (W5-05).
	loads singleflight.Group
}

// NewService constructs a catalog Service.
func NewService(repo Repository, txPool postgres.Beginner, cache EventCache, stockReader StockReader, log *slog.Logger) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{
		repo:        repo,
		txPool:      txPool,
		cache:       cache,
		stockReader: stockReader,
		cacheTTL:    defaultCacheTTL,
		log:         log,
	}
}

// ListEvents returns active/upcoming published events with stable keyset pagination.
func (s *Service) ListEvents(ctx context.Context, cursorToken string, limit int32) (EventListPage, error) {
	if limit == 0 {
		limit = defaultPageLimit
	}
	if limit < 1 || limit > maxPageLimit {
		return EventListPage{}, fmt.Errorf("%w: limit must be between 1 and %d", ErrInvalidInput, maxPageLimit)
	}

	var cursor *EventCursor
	if cursorToken != "" {
		parsed, err := decodeCursor(cursorToken)
		if err != nil {
			return EventListPage{}, err
		}
		cursor = &parsed
	}

	// Fetch limit+1 rows to detect whether a next page exists cleanly.
	rows, err := s.repo.ListActiveEvents(ctx, cursor, limit+1)
	if err != nil {
		return EventListPage{}, fmt.Errorf("list events: %w", err)
	}

	var nextCursor string
	if len(rows) > int(limit) {
		rows = rows[:limit]
		last := rows[len(rows)-1]
		nextCursor = encodeCursor(EventCursor{
			SaleStartsAt: last.SaleStartsAt.UTC(),
			ID:           last.ID,
		})
	}

	items := make([]EventSummary, 0, len(rows))
	for _, ev := range rows {
		items = append(items, toEventSummary(ev))
	}

	return EventListPage{
		Events:     items,
		NextCursor: nextCursor,
	}, nil
}

// GetEventDetail fetches event detail + categories using short-TTL cache-aside.
func (s *Service) GetEventDetail(ctx context.Context, eventID uuid.UUID) (EventDetail, error) {
	if s.cache != nil {
		cached, hit, err := s.cache.Get(ctx, eventID)
		if err != nil {
			s.log.Warn("catalog cache get failed",
				slog.String("event_id", eventID.String()),
				slog.String("error", err.Error()),
			)
		} else if hit {
			s.log.Debug("catalog event cache hit", slog.String("event_id", eventID.String()))
			return cached, nil
		}
	}

	s.log.Debug("catalog event cache miss", slog.String("event_id", eventID.String()))

	// At a sale opening thousands of queue joins ask for the same event within a second, all while the cache is
	// still cold or just expired. Without this almost every one of them queried PostgreSQL (the W5-05 load test
	// counted 4,374 GetEventByID calls for 5,000 joins) and queued for the connection pool. Concurrent misses now share
	// one load; it runs detached from the first caller's cancellation so the others are not failed by it.
	ch := s.loads.DoChan(eventID.String(), func() (any, error) {
		loadCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), eventLoadTimeout)
		defer cancel()
		return s.loadEventDetail(loadCtx, eventID)
	})
	select {
	case <-ctx.Done():
		return EventDetail{}, ctx.Err()
	case res := <-ch:
		if res.Err != nil {
			return EventDetail{}, res.Err
		}
		detail, ok := res.Val.(EventDetail)
		if !ok {
			return EventDetail{}, fmt.Errorf("event load returned %T", res.Val)
		}
		// Callers share the loaded value: give each its own categories slice.
		detail.Categories = slices.Clone(detail.Categories)
		return detail, nil
	}
}

// loadEventDetail reads the event and its categories (live stock from Redis when available) and caches it.
func (s *Service) loadEventDetail(ctx context.Context, eventID uuid.UUID) (EventDetail, error) {
	ev, err := s.repo.GetEventByID(ctx, eventID)
	if err != nil {
		return EventDetail{}, err
	}

	cats, err := s.repo.ListCategoriesByEventID(ctx, eventID)
	if err != nil {
		return EventDetail{}, fmt.Errorf("list categories for event: %w", err)
	}

	details := make([]CategoryDetail, 0, len(cats))
	for _, c := range cats {
		remaining := max(c.Quota-c.Sold, 0)
		if s.stockReader != nil {
			live, ok, stockErr := s.stockReader.GetRemaining(ctx, c.ID)
			if stockErr != nil {
				s.log.Warn("catalog live stock read failed, falling back to db",
					slog.String("category_id", c.ID.String()),
					slog.String("error", stockErr.Error()),
				)
			} else if ok {
				remaining = live
			}
		}
		details = append(details, CategoryDetail{
			ID:        c.ID,
			Name:      c.Name,
			PriceIDR:  c.PriceIDR,
			Quota:     c.Quota,
			Sold:      c.Sold,
			Remaining: remaining,
		})
	}

	out := EventDetail{
		EventSummary: toEventSummary(ev),
		Categories:   details,
	}

	if s.cache != nil {
		if err := s.cache.Set(ctx, eventID, out, s.cacheTTL); err != nil {
			s.log.Warn("catalog cache set failed",
				slog.String("event_id", eventID.String()),
				slog.String("error", err.Error()),
			)
		}
	}

	return out, nil
}

// CreateEvent creates an event and its ticket categories atomically inside a transaction.
func (s *Service) CreateEvent(ctx context.Context, in CreateEventParams) (EventDetail, error) {
	if !in.SaleEndsAt.After(in.SaleStartsAt) {
		return EventDetail{}, fmt.Errorf("%w: sale_ends_at must be after sale_starts_at", ErrInvalidInput)
	}
	if len(in.Categories) == 0 {
		return EventDetail{}, fmt.Errorf("%w: at least one ticket category is required", ErrInvalidInput)
	}

	status := strings.ToUpper(strings.TrimSpace(in.Status))
	if status == "" {
		status = "PUBLISHED"
	}
	if status != "DRAFT" && status != "PUBLISHED" {
		return EventDetail{}, fmt.Errorf("%w: status must be DRAFT or PUBLISHED", ErrInvalidInput)
	}

	seenNames := make(map[string]struct{}, len(in.Categories))
	for _, c := range in.Categories {
		key := strings.ToLower(strings.TrimSpace(c.Name))
		if _, dup := seenNames[key]; dup {
			return EventDetail{}, fmt.Errorf("%w: duplicate category name %q", ErrInvalidInput, c.Name)
		}
		seenNames[key] = struct{}{}
	}

	var (
		createdEvent Event
		createdCats  []TicketCategory
	)

	createFn := func(repo Repository) error {
		var err error
		createdEvent, err = repo.CreateEvent(ctx, CreateEventInput{
			ID:           uuid.New(),
			Name:         strings.TrimSpace(in.Name),
			Venue:        strings.TrimSpace(in.Venue),
			StartsAt:     in.StartsAt.UTC(),
			SaleStartsAt: in.SaleStartsAt.UTC(),
			SaleEndsAt:   in.SaleEndsAt.UTC(),
			Status:       status,
		})
		if err != nil {
			return err
		}

		createdCats = make([]TicketCategory, 0, len(in.Categories))
		for _, c := range in.Categories {
			cat, err := repo.CreateTicketCategory(ctx, CreateCategoryInput{
				ID:       uuid.New(),
				EventID:  createdEvent.ID,
				Name:     strings.TrimSpace(c.Name),
				PriceIDR: c.PriceIDR,
				Quota:    c.Quota,
			})
			if err != nil {
				return err
			}
			createdCats = append(createdCats, cat)
		}
		return nil
	}

	if s.txPool != nil {
		if err := postgres.WithTx(ctx, s.txPool, func(tx pgx.Tx) error {
			return createFn(s.repo.WithTx(tx))
		}); err != nil {
			return EventDetail{}, err
		}
	} else {
		if err := createFn(s.repo); err != nil {
			return EventDetail{}, err
		}
	}

	catDetails := make([]CategoryDetail, 0, len(createdCats))
	for _, c := range createdCats {
		catDetails = append(catDetails, CategoryDetail{
			ID:        c.ID,
			Name:      c.Name,
			PriceIDR:  c.PriceIDR,
			Quota:     c.Quota,
			Sold:      c.Sold,
			Remaining: c.Quota - c.Sold,
		})
	}

	return EventDetail{
		EventSummary: toEventSummary(createdEvent),
		Categories:   catDetails,
	}, nil
}

func toEventSummary(ev Event) EventSummary {
	return EventSummary{
		ID:           ev.ID,
		Name:         ev.Name,
		Venue:        ev.Venue,
		StartsAt:     ev.StartsAt.UTC(),
		SaleStartsAt: ev.SaleStartsAt.UTC(),
		SaleEndsAt:   ev.SaleEndsAt.UTC(),
		Status:       ev.Status,
	}
}

func encodeCursor(c EventCursor) string {
	raw := c.SaleStartsAt.UTC().Format(time.RFC3339Nano) + "|" + c.ID.String()
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

func decodeCursor(token string) (EventCursor, error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return EventCursor{}, ErrInvalidCursor
	}
	parts := strings.Split(string(raw), "|")
	if len(parts) != 2 {
		return EventCursor{}, ErrInvalidCursor
	}
	ts, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return EventCursor{}, ErrInvalidCursor
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return EventCursor{}, ErrInvalidCursor
	}
	return EventCursor{SaleStartsAt: ts.UTC(), ID: id}, nil
}
