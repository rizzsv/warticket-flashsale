package ticket

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
)

type fakeLister struct {
	res      OrderTickets
	err      error
	gotUser  uuid.UUID
	gotOrder uuid.UUID
}

func (f *fakeLister) OrderTickets(_ context.Context, userID, orderID uuid.UUID) (OrderTickets, error) {
	f.gotUser, f.gotOrder = userID, orderID
	return f.res, f.err
}

func serve(t *testing.T, f *fakeLister, user *auth.Identity, path string) *httptest.ResponseRecorder {
	t.Helper()
	r := chi.NewRouter()
	inject := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if user != nil {
				req = req.WithContext(auth.WithUser(req.Context(), *user))
			}
			next.ServeHTTP(w, req)
		})
	}
	NewHandler(f, slog.New(slog.NewTextHandler(io.Discard, nil))).RegisterRoutes(r, inject)
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestListTickets(t *testing.T) {
	user := auth.Identity{UserID: uuid.New(), Role: auth.RoleUser}
	orderID := uuid.New()
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	f := &fakeLister{res: OrderTickets{OrderID: orderID, OrderStatus: "PAID", ConfirmedAt: &now, Tickets: []Ticket{{
		ID: uuid.New(), Seq: 1, Code: "AAAABBBBCCCCDDDD", EventName: "Konser", CategoryName: "VIP", IssuedAt: now, QRPNG: []byte("png"),
	}}}}
	rec := serve(t, f, &user, "/v1/orders/"+orderID.String()+"/tickets")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if f.gotUser != user.UserID || f.gotOrder != orderID {
		t.Fatal("handler did not scope the lookup to the caller")
	}
	var body struct {
		OrderID     uuid.UUID  `json:"order_id"`
		OrderStatus string     `json:"order_status"`
		ConfirmedAt *time.Time `json:"confirmed_at"`
		EmailSentAt *time.Time `json:"email_sent_at"`
		Tickets     []struct {
			Code string `json:"code"`
			QR   string `json:"qr_png_base64"`
		} `json:"tickets"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if body.OrderID != orderID || body.OrderStatus != "PAID" || body.ConfirmedAt == nil || body.EmailSentAt != nil ||
		len(body.Tickets) != 1 || body.Tickets[0].Code != "AAAABBBBCCCCDDDD" ||
		body.Tickets[0].QR != base64.StdEncoding.EncodeToString([]byte("png")) {
		t.Fatalf("body %s", rec.Body)
	}
}

func TestListTicketsEmptyListIsAnArray(t *testing.T) {
	user := auth.Identity{UserID: uuid.New()}
	f := &fakeLister{res: OrderTickets{OrderID: uuid.New(), OrderStatus: "PAID"}}
	rec := serve(t, f, &user, "/v1/orders/"+uuid.NewString()+"/tickets")
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || rec.Code != http.StatusOK {
		t.Fatal(rec.Code, err)
	}
	if _, ok := body["tickets"].([]any); !ok {
		t.Fatalf("tickets = %v, want []", body["tickets"])
	}
}

func TestListTicketsErrors(t *testing.T) {
	user := auth.Identity{UserID: uuid.New()}
	cases := []struct {
		name   string
		user   *auth.Identity
		path   string
		err    error
		status int
		code   string
	}{
		{"no identity", nil, "/v1/orders/" + uuid.NewString() + "/tickets", nil, http.StatusUnauthorized, "UNAUTHORIZED"},
		{"bad id", &user, "/v1/orders/abc/tickets", nil, http.StatusBadRequest, "INVALID_ORDER_ID"},
		{"not found or not owner", &user, "/v1/orders/" + uuid.NewString() + "/tickets", ErrOrderNotFound, http.StatusNotFound, "ORDER_NOT_FOUND"},
		{"store failure", &user, "/v1/orders/" + uuid.NewString() + "/tickets", errors.New("db down"), http.StatusInternalServerError, "INTERNAL_ERROR"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			rec := serve(t, &fakeLister{err: c.err}, c.user, c.path)
			var body struct {
				Error struct {
					Code string `json:"code"`
				} `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
				t.Fatalf("body %q: %v", rec.Body, err)
			}
			if rec.Code != c.status || body.Error.Code != c.code {
				t.Fatalf("got %d %s, want %d %s", rec.Code, rec.Body, c.status, c.code)
			}
		})
	}
}
