package catalog

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	catalogdb "github.com/rizzsv/warticket-flashsale/internal/catalog/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

type failingEventCache struct {
	getErr error
	setErr error
}

func (f *failingEventCache) Get(_ context.Context, _ uuid.UUID) (EventDetail, bool, error) {
	return EventDetail{}, false, f.getErr
}

func (f *failingEventCache) Set(_ context.Context, _ uuid.UUID, _ EventDetail, _ time.Duration) error {
	return f.setErr
}

func (f *failingEventCache) Delete(_ context.Context, _ uuid.UUID) error {
	return nil
}

type stubStockReader struct {
	remaining map[uuid.UUID]int32
	err       error
}

func (s *stubStockReader) GetRemaining(_ context.Context, categoryID uuid.UUID) (int32, bool, error) {
	if s.err != nil {
		return 0, false, s.err
	}
	rem, ok := s.remaining[categoryID]
	return rem, ok, nil
}

type fakeCatalogTx struct {
	pgx.Tx
}

func (f *fakeCatalogTx) Commit(_ context.Context) error   { return nil }
func (f *fakeCatalogTx) Rollback(_ context.Context) error { return nil }

type fakeCatalogBeginner struct {
	err error
}

func (b *fakeCatalogBeginner) BeginTx(_ context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	if b.err != nil {
		return nil, b.err
	}
	return &fakeCatalogTx{}, nil
}

func TestDecodeCursorEdgeCasesTableDriven(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC().Truncate(time.Millisecond)
	id := uuid.New()
	valid := encodeCursor(EventCursor{SaleStartsAt: now, ID: id})

	tests := []struct {
		name    string
		token   string
		wantErr bool
	}{
		{name: "valid cursor roundtrip", token: valid, wantErr: false},
		{name: "invalid base64", token: "!!!not-base64!!!", wantErr: true},
		{name: "missing separator", token: base64.RawURLEncoding.EncodeToString([]byte("no-pipe-here")), wantErr: true},
		{name: "invalid timestamp", token: base64.RawURLEncoding.EncodeToString([]byte("bad-ts|" + id.String())), wantErr: true},
		{name: "invalid uuid", token: base64.RawURLEncoding.EncodeToString([]byte(now.Format(time.RFC3339Nano) + "|bad-uuid")), wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cur, err := decodeCursor(tc.token)
			if tc.wantErr {
				if !errors.Is(err, ErrInvalidCursor) {
					t.Fatalf("expected ErrInvalidCursor, got %v", err)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if !cur.SaleStartsAt.Equal(now) || cur.ID != id {
				t.Fatalf("roundtrip mismatch: got %+v", cur)
			}
		})
	}
}

func TestCatalogServiceFallbacksAndTransactions(t *testing.T) {
	t.Parallel()

	evID := uuid.New()
	catID := uuid.New()
	now := time.Now().UTC()

	t.Run("GetEventDetail uses Redis stock override and tolerates cache errors", func(t *testing.T) {
		repo := &mockRepo{
			eventByID: map[uuid.UUID]Event{
				evID: {ID: evID, Name: "Fest", Venue: "GBK", StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now, SaleEndsAt: now.Add(24 * time.Hour), Status: "PUBLISHED"},
			},
			catsByEvent: map[uuid.UUID][]TicketCategory{
				evID: {{ID: catID, EventID: evID, Name: "VIP", PriceIDR: 500000, Quota: 100, Sold: 10}},
			},
		}
		cache := &failingEventCache{getErr: errors.New("redis get down"), setErr: errors.New("redis set down")}
		stockReader := &stubStockReader{remaining: map[uuid.UUID]int32{catID: 42}}

		svc := NewService(repo, nil, cache, stockReader, nil)
		detail, err := svc.GetEventDetail(context.Background(), evID)
		if err != nil {
			t.Fatalf("GetEventDetail: %v", err)
		}
		if len(detail.Categories) != 1 || detail.Categories[0].Remaining != 42 {
			t.Fatalf("expected Redis remaining override 42, got %+v", detail.Categories)
		}
	})

	t.Run("GetEventDetail falls back to DB quota-sold when stock reader errors", func(t *testing.T) {
		repo := &mockRepo{
			eventByID: map[uuid.UUID]Event{
				evID: {ID: evID, Name: "Fest", Venue: "GBK", StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now, SaleEndsAt: now.Add(24 * time.Hour), Status: "PUBLISHED"},
			},
			catsByEvent: map[uuid.UUID][]TicketCategory{
				evID: {{ID: catID, EventID: evID, Name: "VIP", PriceIDR: 500000, Quota: 100, Sold: 30}},
			},
		}
		stockReader := &stubStockReader{err: errors.New("redis read timeout")}
		svc := NewService(repo, nil, nil, stockReader, discardLogger())

		detail, err := svc.GetEventDetail(context.Background(), evID)
		if err != nil {
			t.Fatalf("GetEventDetail: %v", err)
		}
		if detail.Categories[0].Remaining != 70 {
			t.Fatalf("expected DB fallback remaining 70, got %d", detail.Categories[0].Remaining)
		}
	})

	t.Run("GetEventDetail propagates ErrNotFound and ListEvents propagates repo error", func(t *testing.T) {
		repo := &mockRepo{
			eventByID: map[uuid.UUID]Event{},
			listErr:   errors.New("pg down"),
		}
		svc := NewService(repo, nil, nil, nil, discardLogger())
		if _, err := svc.GetEventDetail(context.Background(), uuid.New()); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expected ErrNotFound, got %v", err)
		}
		if _, err := svc.ListEvents(context.Background(), "", 10); err == nil {
			t.Fatal("expected list repo error")
		}
	})

	t.Run("CreateEvent runs inside WithTx when txPool is provided", func(t *testing.T) {
		repo := &mockRepo{}
		svc := NewService(repo, &fakeCatalogBeginner{}, nil, nil, discardLogger())
		detail, err := svc.CreateEvent(context.Background(), CreateEventParams{
			Name:         "Arena Live",
			Venue:        "ICE BSD",
			StartsAt:     now.Add(48 * time.Hour),
			SaleStartsAt: now,
			SaleEndsAt:   now.Add(12 * time.Hour),
			Categories:   []CreateEventCategoryParams{{Name: "CAT 1", PriceIDR: 300000, Quota: 50}},
		})
		if err != nil {
			t.Fatalf("CreateEvent with txPool: %v", err)
		}
		if detail.Status != "PUBLISHED" || len(detail.Categories) != 1 {
			t.Fatalf("unexpected detail: %+v", detail)
		}

		// Invalid status rejected.
		if _, err := svc.CreateEvent(context.Background(), CreateEventParams{
			Name:         "Arena Live",
			Venue:        "ICE BSD",
			StartsAt:     now.Add(48 * time.Hour),
			SaleStartsAt: now,
			SaleEndsAt:   now.Add(12 * time.Hour),
			Status:       "ARCHIVED",
			Categories:   []CreateEventCategoryParams{{Name: "CAT 1", PriceIDR: 300000, Quota: 50}},
		}); !errors.Is(err, ErrInvalidInput) {
			t.Fatalf("expected ErrInvalidInput for invalid status, got %v", err)
		}
	})
}

func TestCatalogHandlerAdditionalErrorBranches(t *testing.T) {
	t.Parallel()

	svc := &stubCatalogService{
		listFn: func(_ context.Context, _ string, limit int32) (EventListPage, error) {
			if limit == 99 {
				return EventListPage{}, ErrInvalidInput
			}
			return EventListPage{}, errors.New("db failed")
		},
		detailFn: func(_ context.Context, _ uuid.UUID) (EventDetail, error) {
			return EventDetail{}, errors.New("db failed")
		},
		createFn: func(_ context.Context, in CreateEventParams) (EventDetail, error) {
			if in.Name == "bad-input" {
				return EventDetail{}, ErrInvalidInput
			}
			return EventDetail{}, ErrCategoryNameTaken
		},
	}

	r := chi.NewRouter()
	mw := func(next http.Handler) http.Handler { return next }
	NewHandler(svc, nil).RegisterRoutes(r, nil, mw)

	now := time.Now().UTC()
	validBody := func(name string) string {
		return `{"name":"` + name + `","venue":"GBK","starts_at":"` + now.Add(48*time.Hour).Format(time.RFC3339) + `","sale_starts_at":"` + now.Format(time.RFC3339) + `","sale_ends_at":"` + now.Add(24*time.Hour).Format(time.RFC3339) + `","categories":[{"name":"GA","price_idr":100000,"quota":10}]}`
	}

	tests := []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		wantCode   string
	}{
		{name: "list non-numeric limit -> 400", method: http.MethodGet, target: "/v1/events?limit=abc", wantStatus: http.StatusBadRequest, wantCode: "INVALID_LIMIT"},
		{name: "list ErrInvalidInput -> 422", method: http.MethodGet, target: "/v1/events?limit=99", wantStatus: http.StatusUnprocessableEntity, wantCode: "VALIDATION_ERROR"},
		{name: "list internal error -> 500", method: http.MethodGet, target: "/v1/events?limit=10", wantStatus: http.StatusInternalServerError, wantCode: "INTERNAL_ERROR"},
		{name: "detail internal error -> 500", method: http.MethodGet, target: "/v1/events/" + uuid.New().String(), wantStatus: http.StatusInternalServerError, wantCode: "INTERNAL_ERROR"},
		{name: "create ErrInvalidInput -> 422", method: http.MethodPost, target: "/v1/admin/events", body: validBody("bad-input"), wantStatus: http.StatusUnprocessableEntity, wantCode: "VALIDATION_ERROR"},
		{name: "create ErrDuplicateCategory -> 409", method: http.MethodPost, target: "/v1/admin/events", body: validBody("dup-cat"), wantStatus: http.StatusConflict, wantCode: "DUPLICATE_CATEGORY"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)
			if rec.Code != tc.wantStatus {
				t.Fatalf("expected %d, got %d (body: %s)", tc.wantStatus, rec.Code, rec.Body.String())
			}
			var env httpx.ErrorEnvelope
			if err := json.NewDecoder(rec.Body).Decode(&env); err != nil {
				t.Fatalf("decode error: %v", err)
			}
			if env.Error.Code != tc.wantCode {
				t.Fatalf("expected code %q, got %q", tc.wantCode, env.Error.Code)
			}
		})
	}
}

func TestCatalogMapAndKeyHelpers(t *testing.T) {
	t.Parallel()

	evID := uuid.New()
	catID := uuid.New()
	now := time.Now().UTC()

	if got := eventCacheKey(evID); got != "cache:event:"+evID.String() {
		t.Fatalf("unexpected eventCacheKey: %q", got)
	}
	ev := mapEvent(catalogdb.Event{ID: evID, Name: "Show", Venue: "Hall", StartsAt: now, SaleStartsAt: now, SaleEndsAt: now.Add(time.Hour), Status: "PUBLISHED"})
	if ev.ID != evID || ev.Name != "Show" {
		t.Fatalf("unexpected mapEvent: %+v", ev)
	}
	cats := mapCategories([]catalogdb.TicketCategory{{ID: catID, EventID: evID, Name: "GA", PriceIdr: 100000, Quota: 50, Sold: 5}})
	if len(cats) != 1 || cats[0].ID != catID || cats[0].Quota != 50 {
		t.Fatalf("unexpected mapCategories: %+v", cats)
	}

	// Cursor pagination roundtrip + CreateEvent tx error path.
	repo := &mockRepo{
		events: []Event{
			{ID: evID, Name: "Show 1", Venue: "Hall", StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now, SaleEndsAt: now.Add(12 * time.Hour), Status: "PUBLISHED"},
			{ID: uuid.New(), Name: "Show 2", Venue: "Hall", StartsAt: now.Add(72 * time.Hour), SaleStartsAt: now.Add(time.Hour), SaleEndsAt: now.Add(13 * time.Hour), Status: "PUBLISHED"},
		},
	}
	svc := NewService(repo, &fakeCatalogBeginner{err: errors.New("tx begin failed")}, nil, nil, discardLogger())
	page1, err := svc.ListEvents(context.Background(), "", 1)
	if err != nil || page1.NextCursor == "" {
		t.Fatalf("expected next cursor on page 1, got page=%+v err=%v", page1, err)
	}
	if _, err := svc.ListEvents(context.Background(), page1.NextCursor, 0); err != nil {
		t.Fatalf("expected page 2 with cursor and default limit to succeed, got %v", err)
	}
	if _, err := svc.CreateEvent(context.Background(), CreateEventParams{
		Name:         "Failing Tx Event",
		Venue:        "Hall",
		StartsAt:     now.Add(48 * time.Hour),
		SaleStartsAt: now,
		SaleEndsAt:   now.Add(12 * time.Hour),
		Categories:   []CreateEventCategoryParams{{Name: "GA", PriceIDR: 100000, Quota: 10}},
	}); err == nil {
		t.Fatal("expected tx begin error to propagate")
	}

	// Exercise NewRedisEventCache constructor and NewPostgresRepository.
	if cache := NewRedisEventCache(nil); cache == nil {
		t.Fatal("expected non-nil RedisEventCache")
	}
	if pgRepo := NewPostgresRepository(nil); pgRepo == nil {
		t.Fatal("expected non-nil PostgresRepository")
	}

	// Verify ListCategoriesByEventID and CreateEvent/CreateTicketCategory errors propagate.
	errRepo := &failingCatalogRepo{
		mockRepo: &mockRepo{
			eventByID: map[uuid.UUID]Event{evID: {ID: evID, Name: "E", Venue: "V", Status: "PUBLISHED"}},
			createErr: errors.New("create event failed"),
		},
		listCatsErr:  errors.New("list cats failed"),
		createCatErr: errors.New("create cat failed"),
	}
	errSvc := NewService(errRepo, nil, nil, nil, discardLogger())
	if _, err := errSvc.GetEventDetail(context.Background(), evID); err == nil {
		t.Fatal("expected ListCategoriesByEventID error")
	}
	if _, err := errSvc.CreateEvent(context.Background(), CreateEventParams{
		Name: "E", Venue: "V", StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now, SaleEndsAt: now.Add(12 * time.Hour),
		Categories: []CreateEventCategoryParams{{Name: "GA", PriceIDR: 100000, Quota: 10}},
	}); err == nil {
		t.Fatal("expected CreateEvent error")
	}
	errRepo.createErr = nil
	if _, err := errSvc.CreateEvent(context.Background(), CreateEventParams{
		Name: "E", Venue: "V", StartsAt: now.Add(48 * time.Hour), SaleStartsAt: now, SaleEndsAt: now.Add(12 * time.Hour),
		Categories: []CreateEventCategoryParams{{Name: "GA", PriceIDR: 100000, Quota: 10}},
	}); err == nil {
		t.Fatal("expected CreateTicketCategory error")
	}
}

type failingCatalogRepo struct {
	*mockRepo
	listCatsErr  error
	createCatErr error
}

func (f *failingCatalogRepo) ListCategoriesByEventID(ctx context.Context, eventID uuid.UUID) ([]TicketCategory, error) {
	if f.listCatsErr != nil {
		return nil, f.listCatsErr
	}
	return f.mockRepo.ListCategoriesByEventID(ctx, eventID)
}

func (f *failingCatalogRepo) CreateTicketCategory(ctx context.Context, in CreateCategoryInput) (TicketCategory, error) {
	if f.createCatErr != nil {
		return TicketCategory{}, f.createCatErr
	}
	return f.mockRepo.CreateTicketCategory(ctx, in)
}
