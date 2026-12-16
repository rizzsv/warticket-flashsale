package reconcile

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

type fakeReconciler struct {
	calls []Mode
	src   Source
	res   Result
	err   error
}

func (f *fakeReconciler) Reconcile(_ context.Context, id uuid.UUID, mode Mode, src Source) (Result, error) {
	f.calls = append(f.calls, mode)
	f.src = src
	r := f.res
	r.CategoryID = id
	return r, f.err
}

func serve(t *testing.T, h *Handler, target string, mws ...func(http.Handler) http.Handler) *httptest.ResponseRecorder {
	t.Helper()
	r := chi.NewRouter()
	h.RegisterRoutes(r, mws...)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, target, nil))
	return rec
}

func TestReconcileHandlerModes(t *testing.T) {
	id := uuid.New()
	for query, want := range map[string]Mode{"": ModeReport, "?fix=false": ModeReport, "?fix=true": ModeFix} {
		f := &fakeReconciler{res: Result{Action: ActionReported, Expected: 65, Actual: i32(80), Difference: 15}}
		rec := serve(t, NewHandler(f, discard()), "/v1/admin/categories/"+id.String()+"/reconcile"+query)
		if rec.Code != http.StatusOK || len(f.calls) != 1 || f.calls[0] != want || f.src != SourceAdmin {
			t.Fatalf("%q: %d %s calls=%v", query, rec.Code, rec.Body, f.calls)
		}
		body := rec.Body.String()
		for _, field := range []string{`"category_id":"` + id.String(), `"action":"REPORTED"`, `"expected":65`, `"actual":80`, `"difference":15`, `"breakdown"`} {
			if !strings.Contains(body, field) {
				t.Fatalf("%q: body %s lacks %s", query, body, field)
			}
		}
	}
}

func TestReconcileHandlerErrors(t *testing.T) {
	id := uuid.New().String()
	cases := []struct {
		target string
		err    error
		code   int
		want   string
	}{
		{"/v1/admin/categories/not-a-uuid/reconcile", nil, http.StatusBadRequest, "INVALID_CATEGORY_ID"},
		{"/v1/admin/categories/" + id + "/reconcile?fix=yes", nil, http.StatusBadRequest, "INVALID_FIX"},
		{"/v1/admin/categories/" + id + "/reconcile", ErrCategoryNotFound, http.StatusNotFound, "CATEGORY_NOT_FOUND"},
		{"/v1/admin/categories/" + id + "/reconcile?fix=true", ErrInProgress, http.StatusConflict, "RECONCILE_IN_PROGRESS"},
		{"/v1/admin/categories/" + id + "/reconcile", errBoom, http.StatusInternalServerError, "INTERNAL_ERROR"},
	}
	for _, c := range cases {
		f := &fakeReconciler{err: c.err}
		rec := serve(t, NewHandler(f, discard()), c.target)
		if rec.Code != c.code || !strings.Contains(rec.Body.String(), c.want) || strings.Contains(rec.Body.String(), "boom") {
			t.Errorf("%s (%v): %d %s", c.target, c.err, rec.Code, rec.Body)
		}
		if c.err == nil && len(f.calls) != 0 {
			t.Errorf("%s: invalid request reached the service", c.target)
		}
	}
}

// The route is mounted behind the admin middlewares it is given.
func TestReconcileHandlerRunsAdminMiddlewares(t *testing.T) {
	deny := func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusForbidden) })
	}
	f := &fakeReconciler{}
	rec := serve(t, NewHandler(f, discard()), "/v1/admin/categories/"+uuid.NewString()+"/reconcile?fix=true", nil, deny)
	if rec.Code != http.StatusForbidden || len(f.calls) != 0 {
		t.Fatalf("middleware bypassed: %d calls=%v", rec.Code, f.calls)
	}
}
