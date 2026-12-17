//go:build integration

package waitingroom

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
)

type fakeEvents map[uuid.UUID]catalog.EventDetail

func (f fakeEvents) GetEventDetail(_ context.Context, id uuid.UUID) (catalog.EventDetail, error) {
	if ev, ok := f[id]; ok {
		return ev, nil
	}
	if id == brokenEvent {
		return catalog.EventDetail{}, errors.New("db down")
	}
	return catalog.EventDetail{}, catalog.ErrNotFound
}

var brokenEvent = uuid.MustParse("00000000-0000-4000-8000-00000000dead")

// The HTTP layer: join and status views, error codes, admin settings and the role check.
func TestIntegrationHandler(t *testing.T) {
	s := fresh(t)
	now := time.Now()
	onSale, ended := uuid.New(), uuid.New()
	events := fakeEvents{
		onSale: {EventSummary: catalog.EventSummary{ID: onSale, Status: "PUBLISHED", SaleStartsAt: now.Add(-time.Hour), SaleEndsAt: now.Add(time.Hour)}},
		ended:  {EventSummary: catalog.EventSummary{ID: ended, Status: "PUBLISHED", SaleStartsAt: now.Add(-2 * time.Hour), SaleEndsAt: now.Add(-time.Hour)}},
	}
	signer, err := NewTokenSigner(testSecret, "warticket-api")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{DefaultAdmitRate: 2, AdmissionTTL: time.Minute, Interval: time.Second}
	h := NewHandler(NewService(s, signer, events, cfg, quietLog()), quietLog())
	r := chi.NewRouter()
	asUser := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			u, err := uuid.Parse(req.Header.Get("X-Test-User"))
			if err != nil {
				http.Error(w, "no user", http.StatusUnauthorized)
				return
			}
			role := auth.RoleUser
			if req.Header.Get("X-Test-Admin") != "" {
				role = auth.RoleAdmin
			}
			next.ServeHTTP(w, req.WithContext(auth.WithUser(req.Context(), auth.Identity{UserID: u, Role: role})))
		})
	}
	h.RegisterRoutes(r, asUser, auth.RequireRole(auth.RoleAdmin, quietLog()))
	srv := httptest.NewServer(r)
	defer srv.Close()

	call := func(method, path string, user uuid.UUID, admin bool, body string) (int, http.Header, map[string]any) {
		t.Helper()
		var rd io.Reader
		if body != "" {
			rd = strings.NewReader(body)
		}
		req, err := http.NewRequestWithContext(context.Background(), method, srv.URL+path, rd)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("X-Test-User", user.String())
		if admin {
			req.Header.Set("X-Test-Admin", "1")
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		raw, err := io.ReadAll(res.Body)
		if cerr := res.Body.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			t.Fatal(err)
		}
		out := map[string]any{}
		if len(raw) > 0 {
			if err := json.Unmarshal(raw, &out); err != nil {
				t.Fatalf("%s %s: %q", method, path, raw)
			}
		}
		return res.StatusCode, res.Header, out
	}
	errCode := func(body map[string]any) string {
		e, ok := body["error"].(map[string]any)
		if !ok {
			return ""
		}
		c, ok := e["code"].(string)
		if !ok {
			return ""
		}
		return c
	}

	a, b := uuid.New(), uuid.New()
	base := "/v1/events/" + onSale.String() + "/queue"
	if st, _, body := call(http.MethodGet, base+"/status", a, false, ""); st != http.StatusNotFound || errCode(body) != "NOT_IN_QUEUE" {
		t.Fatalf("status before join: %d %v", st, body)
	}
	for _, u := range []uuid.UUID{a, b} {
		if st, _, body := call(http.MethodPost, base+"/join", u, false, ""); st != http.StatusOK || body["status"] != StatusWaiting {
			t.Fatalf("join: %d %v", st, body)
		}
	}
	st, hdr, body := call(http.MethodGet, base+"/status", b, false, "")
	if st != http.StatusOK || body["position"] != float64(2) || body["estimated_wait_seconds"] != float64(1) ||
		hdr.Get("Retry-After") != "1" || hdr.Get("Cache-Control") != "no-store" {
		t.Fatalf("status of the second user: %d %v %v", st, body, hdr)
	}
	for path, want := range map[string]int{
		"/v1/events/" + ended.String() + "/queue/join":       http.StatusConflict,
		"/v1/events/" + uuid.NewString() + "/queue/join":     http.StatusNotFound,
		"/v1/events/not-a-uuid/queue/join":                   http.StatusBadRequest,
		"/v1/events/" + brokenEvent.String() + "/queue/join": http.StatusInternalServerError,
	} {
		if st, _, body := call(http.MethodPost, path, a, false, ""); st != want {
			t.Errorf("POST %s: %d %v, want %d", path, st, body, want)
		}
	}

	admin := "/v1/admin/events/" + onSale.String() + "/queue"
	if st, _, _ := call(http.MethodGet, admin, a, false, ""); st != http.StatusForbidden {
		t.Fatalf("user reads admin queue: %d", st)
	}
	for body, want := range map[string]int{`{"admit_rate":0}`: 422, `{"admit_rate":100001}`: 422, `{bad`: 400, `{"admit_rate":7}`: 200} {
		if st, _, resp := call(http.MethodPut, admin+"/admit-rate", a, true, body); st != want {
			t.Errorf("PUT admit-rate %s: %d %v, want %d", body, st, resp, want)
		}
	}
	if st, _, _ := call(http.MethodPut, "/v1/admin/events/"+uuid.NewString()+"/queue/admit-rate", a, true, `{"admit_rate":7}`); st != http.StatusNotFound {
		t.Fatalf("admit rate for unknown event: %d", st)
	}
	st, _, body = call(http.MethodGet, admin, a, true, "")
	if st != http.StatusOK || body["waiting"] != float64(2) || body["admit_rate"] != float64(7) || body["rate_overridden"] != true {
		t.Fatalf("admin queue info: %d %v", st, body)
	}
	if st, _, body := call(http.MethodGet, base+"/status", b, false, ""); body["admit_rate"] != float64(7) {
		t.Fatalf("status after override: %d %v", st, body)
	}
}
