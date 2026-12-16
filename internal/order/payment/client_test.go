package payment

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

	"github.com/google/uuid"
)

func TestCreateIntentSendsContractAndReturnsRef(t *testing.T) {
	orderID := uuid.New()
	var gotBody map[string]any
	var gotKey, gotCT, gotPath, gotMethod string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		gotKey, gotCT = r.Header.Get("Idempotency-Key"), r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decode request body: %v", err)
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		writeString(w, `{"payment_ref":"pay_123","order_id":"`+orderID.String()+`"}`)
	}))
	defer srv.Close()

	c, err := NewHTTPClient(srv.URL+"/", time.Second)
	if err != nil {
		t.Fatal(err)
	}
	intent, err := c.CreateIntent(context.Background(), IntentRequest{OrderID: orderID, AmountIDR: 1500, CallbackURL: "http://api/cb"})
	if err != nil {
		t.Fatal(err)
	}
	if intent.PaymentRef != "pay_123" {
		t.Fatalf("ref = %q", intent.PaymentRef)
	}
	if gotMethod != http.MethodPost || gotPath != "/intents" || gotCT != "application/json" || gotKey != orderID.String() {
		t.Fatalf("request mismatch: %s %s ct=%q key=%q", gotMethod, gotPath, gotCT, gotKey)
	}
	if gotBody["order_id"] != orderID.String() || gotBody["amount"] != float64(1500) || gotBody["callback_url"] != "http://api/cb" {
		t.Fatalf("body mismatch: %v", gotBody)
	}
}

func TestCreateIntentTimesOutInsteadOfWaitingForever(t *testing.T) {
	srv, release := newHangingServer()
	defer srv.Close()
	defer close(release)

	c, err := NewHTTPClient(srv.URL, 100*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	_, err = c.CreateIntent(context.Background(), IntentRequest{OrderID: uuid.New(), AmountIDR: 1})
	if !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("client waited %s; timeout not enforced", elapsed)
	}
}

func TestCreateIntentHonoursContextCancellation(t *testing.T) {
	srv, release := newHangingServer()
	defer srv.Close()
	defer close(release)

	c := mustClient(t, srv.URL, time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := c.CreateIntent(ctx, IntentRequest{OrderID: uuid.New()}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

func writeString(w io.Writer, s string) {
	if _, err := io.WriteString(w, s); err != nil {
		panic(err)
	}
}

func mustClient(t *testing.T, baseURL string, timeout time.Duration) *HTTPClient {
	t.Helper()
	c, err := NewHTTPClient(baseURL, timeout)
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	return c
}

// newHangingServer never answers until release is closed. The body is drained first so the server can
// notice a client disconnect; closing release lets httptest.Server.Close finish.
func newHangingServer() (*httptest.Server, chan struct{}) {
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		if _, err := io.Copy(io.Discard, r.Body); err != nil {
			return
		}
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	return srv, release
}

func TestCreateIntentRejectsBadResponses(t *testing.T) {
	cases := map[string]http.HandlerFunc{
		"server error": func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) },
		"bad request":  func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadRequest) },
		"not json":     func(w http.ResponseWriter, _ *http.Request) { writeString(w, "<html>") },
		"empty ref":    func(w http.ResponseWriter, _ *http.Request) { writeString(w, `{"payment_ref":"  "}`) },
		"huge ref": func(w http.ResponseWriter, _ *http.Request) {
			writeString(w, `{"payment_ref":"`+strings.Repeat("x", 200)+`"}`)
		},
		"redirect": func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "http://elsewhere.invalid/intents", http.StatusTemporaryRedirect)
		},
	}
	for name, h := range cases {
		t.Run(name, func(t *testing.T) {
			srv := httptest.NewServer(h)
			defer srv.Close()
			c := mustClient(t, srv.URL, time.Second)
			if _, err := c.CreateIntent(context.Background(), IntentRequest{OrderID: uuid.New()}); !errors.Is(err, ErrUnavailable) {
				t.Fatalf("err = %v, want ErrUnavailable", err)
			}
		})
	}
}

func TestCreateIntentUnreachableGateway(t *testing.T) {
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close()

	c := mustClient(t, url, time.Second)
	if _, err := c.CreateIntent(context.Background(), IntentRequest{OrderID: uuid.New()}); !errors.Is(err, ErrUnavailable) {
		t.Fatalf("err = %v, want ErrUnavailable", err)
	}
}

func TestNewHTTPClientValidation(t *testing.T) {
	for _, tc := range []struct {
		url     string
		timeout time.Duration
	}{
		{"http://gw", 0},
		{"gw:8090", time.Second},
		{"ftp://gw", time.Second},
		{"http://", time.Second},
		{"::", time.Second},
	} {
		if _, err := NewHTTPClient(tc.url, tc.timeout); err == nil {
			t.Fatalf("NewHTTPClient(%q, %s) must fail", tc.url, tc.timeout)
		}
	}
}
