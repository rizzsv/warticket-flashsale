package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

type stubCatalogService struct {
	listFn   func(ctx context.Context, cursor string, limit int32) (EventListPage, error)
	detailFn func(ctx context.Context, id uuid.UUID) (EventDetail, error)
	createFn func(ctx context.Context, in CreateEventParams) (EventDetail, error)
}

func (s *stubCatalogService) ListEvents(ctx context.Context, cursor string, limit int32) (EventListPage, error) {
	return s.listFn(ctx, cursor, limit)
}

func (s *stubCatalogService) GetEventDetail(ctx context.Context, id uuid.UUID) (EventDetail, error) {
	return s.detailFn(ctx, id)
}

func (s *stubCatalogService) CreateEvent(ctx context.Context, in CreateEventParams) (EventDetail, error) {
	return s.createFn(ctx, in)
}

func TestHandlerEndpoints(t *testing.T) {
	evID := uuid.New()
	now := time.Now().UTC()

	svc := &stubCatalogService{
		listFn: func(_ context.Context, cursor string, _ int32) (EventListPage, error) {
			if cursor == "bad" {
				return EventListPage{}, ErrInvalidCursor
			}
			return EventListPage{
				Events: []EventSummary{{ID: evID, Name: "Concert", Venue: "GBK", Status: "PUBLISHED"}},
			}, nil
		},
		detailFn: func(_ context.Context, id uuid.UUID) (EventDetail, error) {
			if id == evID {
				return EventDetail{
					EventSummary: EventSummary{ID: evID, Name: "Concert", Venue: "GBK", Status: "PUBLISHED"},
					Categories:   []CategoryDetail{{ID: uuid.New(), Name: "GA", PriceIDR: 150000, Quota: 10, Sold: 2, Remaining: 8}},
				}, nil
			}
			return EventDetail{}, ErrNotFound
		},
		createFn: func(_ context.Context, in CreateEventParams) (EventDetail, error) {
			if in.Name == "boom-internal" {
				return EventDetail{}, errors.New("pq: secret internal error")
			}
			return EventDetail{
				EventSummary: EventSummary{ID: evID, Name: in.Name, Venue: in.Venue, Status: "PUBLISHED"},
				Categories:   []CategoryDetail{{ID: uuid.New(), Name: in.Categories[0].Name, PriceIDR: in.Categories[0].PriceIDR, Quota: in.Categories[0].Quota, Remaining: in.Categories[0].Quota}},
			}, nil
		},
	}

	r := chi.NewRouter()
	NewHandler(svc, discardLogger()).RegisterRoutes(r, nil)

	tests := []struct {
		name       string
		method     string
		target     string
		body       string
		wantStatus int
		wantCode   string
	}{
		{
			name:       "list events 200",
			method:     http.MethodGet,
			target:     "/v1/events?limit=20",
			wantStatus: http.StatusOK,
		},
		{
			name:       "list events bad cursor 400",
			method:     http.MethodGet,
			target:     "/v1/events?cursor=bad",
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_CURSOR",
		},
		{
			name:       "get event detail 200",
			method:     http.MethodGet,
			target:     "/v1/events/" + evID.String(),
			wantStatus: http.StatusOK,
		},
		{
			name:       "get event detail bad uuid 400",
			method:     http.MethodGet,
			target:     "/v1/events/not-a-uuid",
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_EVENT_ID",
		},
		{
			name:       "get event detail 404",
			method:     http.MethodGet,
			target:     "/v1/events/" + uuid.New().String(),
			wantStatus: http.StatusNotFound,
			wantCode:   "EVENT_NOT_FOUND",
		},
		{
			name:       "create event unknown field rejected 400",
			method:     http.MethodPost,
			target:     "/v1/admin/events",
			body:       `{"name":"Concert","venue":"GBK","unknown_field":123}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_REQUEST",
		},
		{
			name:       "create event oversized body rejected 400",
			method:     http.MethodPost,
			target:     "/v1/admin/events",
			body:       `{"name":"` + strings.Repeat("x", 1<<20+64) + `"}`,
			wantStatus: http.StatusBadRequest,
			wantCode:   "INVALID_REQUEST",
		},
		{
			name:       "create event missing required fields rejected 422",
			method:     http.MethodPost,
			target:     "/v1/admin/events",
			body:       `{"name":"AB"}`,
			wantStatus: http.StatusUnprocessableEntity,
			wantCode:   "VALIDATION_ERROR",
		},
		{
			name:       "create event internal error hides sql details 500",
			method:     http.MethodPost,
			target:     "/v1/admin/events",
			body:       `{"name":"boom-internal","venue":"GBK","starts_at":"` + now.Add(48*time.Hour).Format(time.RFC3339) + `","sale_starts_at":"` + now.Format(time.RFC3339) + `","sale_ends_at":"` + now.Add(24*time.Hour).Format(time.RFC3339) + `","categories":[{"name":"GA","price_idr":100000,"quota":10}]}`,
			wantStatus: http.StatusInternalServerError,
			wantCode:   "INTERNAL_ERROR",
		},
		{
			name:       "create event 201",
			method:     http.MethodPost,
			target:     "/v1/admin/events",
			body:       `{"name":"Flash Sale Live","venue":"GBK","starts_at":"` + now.Add(48*time.Hour).Format(time.RFC3339) + `","sale_starts_at":"` + now.Format(time.RFC3339) + `","sale_ends_at":"` + now.Add(24*time.Hour).Format(time.RFC3339) + `","categories":[{"name":"GA","price_idr":100000,"quota":10}]}`,
			wantStatus: http.StatusCreated,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(tc.method, tc.target, strings.NewReader(tc.body))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			r.ServeHTTP(rec, req)

			if rec.Code != tc.wantStatus {
				t.Fatalf("expected status %d, got %d (body: %s)", tc.wantStatus, rec.Code, rec.Body.String())
			}

			if tc.wantCode != "" {
				var env httpx.ErrorEnvelope
				if err := json.NewDecoder(rec.Body).Decode(&env); err != nil {
					t.Fatalf("decode error envelope: %v", err)
				}
				if env.Error.Code != tc.wantCode {
					t.Fatalf("expected error code %q, got %q", tc.wantCode, env.Error.Code)
				}
				if strings.Contains(env.Error.Message, "pq:") {
					t.Fatalf("error message leaked internal details: %q", env.Error.Message)
				}
			}
		})
	}
}
