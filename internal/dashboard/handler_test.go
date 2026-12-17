package dashboard

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
)

func router() http.Handler {
	r := chi.NewRouter()
	deny := func(http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) })
	}
	pass := func(next http.Handler) http.Handler { return next }
	NewHandler(nil, slog.New(slog.NewTextHandler(io.Discard, nil))).RegisterRoutes(r, deny, pass)
	return r
}

func serve(h http.Handler, path string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestPageIsAShellWithStrictHeaders(t *testing.T) {
	h := router()
	rec := serve(h, "/admin?event=6f1c1f0e-8f5c-4a43-9f43-3e0d1c1e2a10")
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("page: %d %v", rec.Code, rec.Header())
	}
	for k, v := range map[string]string{
		"Content-Security-Policy": contentSecurityPolicy, "X-Content-Type-Options": "nosniff",
		"X-Frame-Options": "DENY", "Referrer-Policy": "no-referrer", "Cache-Control": "no-store",
	} {
		if rec.Header().Get(k) != v {
			t.Errorf("%s = %q, want %q", k, rec.Header().Get(k), v)
		}
	}
	if !strings.Contains(rec.Header().Get("Content-Security-Policy"), "script-src 'self'") || strings.Contains(contentSecurityPolicy, "unsafe") {
		t.Errorf("CSP must allow only this origin's scripts: %s", contentSecurityPolicy)
	}
	if !strings.Contains(body, `data-event-id="6f1c1f0e-8f5c-4a43-9f43-3e0d1c1e2a10"`) || !strings.Contains(body, `data-poll-ms="2000"`) {
		t.Errorf("page data missing: %s", body)
	}
	if strings.Contains(body, "<script>") || strings.Contains(body, "onclick=") || strings.Contains(body, "onload=") {
		t.Error("the page must not carry inline script")
	}

	// Anything that is not a UUID is dropped, so nothing from the query string reaches the page.
	rec = serve(h, `/admin?event=%22%3E%3Cscript%3Ealert(1)%3C/script%3E`)
	if strings.Contains(rec.Body.String(), "alert(1)") || !strings.Contains(rec.Body.String(), `data-event-id=""`) {
		t.Errorf("query string reflected: %s", rec.Body.String())
	}
}

func TestAssetsAndTheStatsRouteIsProtected(t *testing.T) {
	h := router()
	for path, ct := range map[string]string{"/admin/assets/admin.js": "text/javascript", "/admin/assets/admin.css": "text/css",
		"/admin/assets/favicon.svg": "image/svg+xml"} {
		rec := serve(h, path)
		if rec.Code != http.StatusOK || !strings.HasPrefix(rec.Header().Get("Content-Type"), ct) ||
			rec.Header().Get("X-Content-Type-Options") != "nosniff" || rec.Body.Len() == 0 {
			t.Errorf("%s: %d %v", path, rec.Code, rec.Header())
		}
	}
	js, err := web.ReadFile("web/admin.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, banned := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function"} {
		if strings.Contains(string(js), banned) {
			t.Errorf("admin.js uses %s: server data must be rendered as text", banned)
		}
	}
	if rec := serve(h, "/v1/admin/events/6f1c1f0e-8f5c-4a43-9f43-3e0d1c1e2a10/stats"); rec.Code != http.StatusUnauthorized {
		t.Errorf("stats without auth: %d", rec.Code)
	}
}
