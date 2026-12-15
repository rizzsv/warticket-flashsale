package catalog

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type mockRepo struct {
	events       []Event
	eventByID    map[uuid.UUID]Event
	catsByEvent  map[uuid.UUID][]TicketCategory
	listErr      error
	getEventErr  error
	createErr    error
	getEventHits int
}

func (m *mockRepo) ListActiveEvents(_ context.Context, _ *EventCursor, limit int32) ([]Event, error) {
	if m.listErr != nil {
		return nil, m.listErr
	}
	if int(limit) < len(m.events) {
		return m.events[:limit], nil
	}
	return m.events, nil
}

func (m *mockRepo) GetEventByID(_ context.Context, id uuid.UUID) (Event, error) {
	m.getEventHits++
	if m.getEventErr != nil {
		return Event{}, m.getEventErr
	}
	ev, ok := m.eventByID[id]
	if !ok {
		return Event{}, ErrNotFound
	}
	return ev, nil
}

func (m *mockRepo) ListCategoriesByEventID(_ context.Context, eventID uuid.UUID) ([]TicketCategory, error) {
	return m.catsByEvent[eventID], nil
}

func (m *mockRepo) ListAllPublishedCategories(_ context.Context) ([]TicketCategory, error) {
	return nil, nil
}

func (m *mockRepo) GetCategoryByID(_ context.Context, _ uuid.UUID) (TicketCategory, error) {
	return TicketCategory{}, ErrNotFound
}

func (m *mockRepo) GetCategoryForUpdate(_ context.Context, _ uuid.UUID) (TicketCategory, error) {
	return TicketCategory{}, ErrNotFound
}

func (m *mockRepo) CreateEvent(_ context.Context, in CreateEventInput) (Event, error) {
	if m.createErr != nil {
		return Event{}, m.createErr
	}
	return Event{
		ID:           in.ID,
		Name:         in.Name,
		Venue:        in.Venue,
		StartsAt:     in.StartsAt,
		SaleStartsAt: in.SaleStartsAt,
		SaleEndsAt:   in.SaleEndsAt,
		Status:       in.Status,
	}, nil
}

func (m *mockRepo) CreateTicketCategory(_ context.Context, in CreateCategoryInput) (TicketCategory, error) {
	return TicketCategory{
		ID:       in.ID,
		EventID:  in.EventID,
		Name:     in.Name,
		PriceIDR: in.PriceIDR,
		Quota:    in.Quota,
		Sold:     0,
	}, nil
}

func (m *mockRepo) IncrementSold(_ context.Context, _ uuid.UUID, _ int32) (TicketCategory, error) {
	return TicketCategory{}, ErrInsufficientQuota
}

func (m *mockRepo) WithTx(_ pgx.Tx) Repository {
	return m
}

type memoryEventCache struct {
	data map[uuid.UUID]EventDetail
}

func (c *memoryEventCache) Get(_ context.Context, id uuid.UUID) (EventDetail, bool, error) {
	v, ok := c.data[id]
	return v, ok, nil
}

func (c *memoryEventCache) Set(_ context.Context, id uuid.UUID, detail EventDetail, _ time.Duration) error {
	c.data[id] = detail
	return nil
}

func (c *memoryEventCache) Delete(_ context.Context, id uuid.UUID) error {
	delete(c.data, id)
	return nil
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func TestServiceListEvents(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	ev1 := Event{ID: uuid.New(), Name: "Event A", Venue: "Hall A", StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now, SaleEndsAt: now.Add(24 * time.Hour), Status: "PUBLISHED"}
	ev2 := Event{ID: uuid.New(), Name: "Event B", Venue: "Hall B", StartsAt: now.Add(72 * time.Hour), SaleStartsAt: now.Add(time.Hour), SaleEndsAt: now.Add(25 * time.Hour), Status: "PUBLISHED"}
	ev3 := Event{ID: uuid.New(), Name: "Event C", Venue: "Hall C", StartsAt: now.Add(96 * time.Hour), SaleStartsAt: now.Add(2 * time.Hour), SaleEndsAt: now.Add(26 * time.Hour), Status: "PUBLISHED"}

	tests := []struct {
		name           string
		cursor         string
		limit          int32
		events         []Event
		wantCount      int
		wantNextCursor bool
		wantErr        error
	}{
		{
			name:           "first page with next cursor",
			limit:          2,
			events:         []Event{ev1, ev2, ev3},
			wantCount:      2,
			wantNextCursor: true,
		},
		{
			name:           "last page has no next cursor",
			limit:          5,
			events:         []Event{ev1, ev2},
			wantCount:      2,
			wantNextCursor: false,
		},
		{
			name:    "rejects invalid cursor",
			cursor:  "not-valid-base64!!!",
			limit:   10,
			wantErr: ErrInvalidCursor,
		},
		{
			name:    "rejects limit above cap",
			limit:   200,
			wantErr: ErrInvalidInput,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			repo := &mockRepo{events: tc.events}
			svc := NewService(repo, nil, nil, nil, discardLogger())

			page, err := svc.ListEvents(context.Background(), tc.cursor, tc.limit)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(page.Events) != tc.wantCount {
				t.Fatalf("expected %d events, got %d", tc.wantCount, len(page.Events))
			}
			if (page.NextCursor != "") != tc.wantNextCursor {
				t.Fatalf("expected next_cursor present=%v, got %q", tc.wantNextCursor, page.NextCursor)
			}
		})
	}
}

func TestServiceGetEventDetailCacheAside(t *testing.T) {
	evID := uuid.New()
	catID := uuid.New()
	now := time.Now().UTC()

	repo := &mockRepo{
		eventByID: map[uuid.UUID]Event{
			evID: {
				ID:           evID,
				Name:         "Flash Concert",
				Venue:        "GBK",
				StartsAt:     now.Add(24 * time.Hour),
				SaleStartsAt: now,
				SaleEndsAt:   now.Add(12 * time.Hour),
				Status:       "PUBLISHED",
			},
		},
		catsByEvent: map[uuid.UUID][]TicketCategory{
			evID: {
				{ID: catID, EventID: evID, Name: "VIP", PriceIDR: 1500000, Quota: 100, Sold: 25},
			},
		},
	}
	cache := &memoryEventCache{data: make(map[uuid.UUID]EventDetail)}
	svc := NewService(repo, nil, cache, nil, discardLogger())

	// First call misses cache and queries repository.
	detail1, err := svc.GetEventDetail(context.Background(), evID)
	if err != nil {
		t.Fatalf("first GetEventDetail: %v", err)
	}
	if repo.getEventHits != 1 {
		t.Fatalf("expected 1 repo hit after cache miss, got %d", repo.getEventHits)
	}
	if len(detail1.Categories) != 1 || detail1.Categories[0].Remaining != 75 {
		t.Fatalf("unexpected category detail: %+v", detail1.Categories)
	}

	// Second call hits cache and must NOT query repository again.
	detail2, err := svc.GetEventDetail(context.Background(), evID)
	if err != nil {
		t.Fatalf("second GetEventDetail: %v", err)
	}
	if repo.getEventHits != 1 {
		t.Fatalf("expected repo hits to remain 1 on cache hit, got %d", repo.getEventHits)
	}
	if detail2.ID != detail1.ID || detail2.Categories[0].Remaining != 75 {
		t.Fatalf("cached detail mismatch: %+v", detail2)
	}
}

func TestServiceCreateEventValidation(t *testing.T) {
	now := time.Now().UTC()
	tests := []struct {
		name    string
		in      CreateEventParams
		wantErr error
	}{
		{
			name: "valid event with categories",
			in: CreateEventParams{
				Name:         "Rock Fest",
				Venue:        "JIExpo",
				StartsAt:     now.Add(48 * time.Hour),
				SaleStartsAt: now,
				SaleEndsAt:   now.Add(24 * time.Hour),
				Status:       "PUBLISHED",
				Categories: []CreateEventCategoryParams{
					{Name: "Regular", PriceIDR: 200000, Quota: 100},
				},
			},
		},
		{
			name: "sale_ends_at before sale_starts_at",
			in: CreateEventParams{
				Name:         "Bad Window",
				Venue:        "JIExpo",
				StartsAt:     now.Add(48 * time.Hour),
				SaleStartsAt: now.Add(10 * time.Hour),
				SaleEndsAt:   now,
				Categories: []CreateEventCategoryParams{
					{Name: "Regular", PriceIDR: 200000, Quota: 100},
				},
			},
			wantErr: ErrInvalidInput,
		},
		{
			name: "duplicate category name",
			in: CreateEventParams{
				Name:         "Dup Cat",
				Venue:        "JIExpo",
				StartsAt:     now.Add(48 * time.Hour),
				SaleStartsAt: now,
				SaleEndsAt:   now.Add(10 * time.Hour),
				Categories: []CreateEventCategoryParams{
					{Name: "VIP", PriceIDR: 500000, Quota: 50},
					{Name: "vip", PriceIDR: 600000, Quota: 50},
				},
			},
			wantErr: ErrInvalidInput,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			svc := NewService(&mockRepo{}, nil, nil, nil, discardLogger())
			got, err := svc.CreateEvent(context.Background(), tc.in)
			if tc.wantErr != nil {
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("expected error %v, got %v", tc.wantErr, err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got.Name != tc.in.Name || len(got.Categories) != len(tc.in.Categories) {
				t.Fatalf("unexpected created event: %+v", got)
			}
		})
	}
}
