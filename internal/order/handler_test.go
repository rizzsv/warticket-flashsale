package order

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
	"github.com/rizzsv/warticket-flashsale/internal/platform/idempotency"
)

type stubCheckouter struct {
	result  CheckoutResult
	err     error
	gotUser uuid.UUID
	gotResv uuid.UUID
	gotKey  string
	calls   int
}

func (s *stubCheckouter) Checkout(_ context.Context, userID, reservationID uuid.UUID, key string) (CheckoutResult, error) {
	s.calls++
	s.gotUser, s.gotResv, s.gotKey = userID, reservationID, key
	return s.result, s.err
}

func withIdentity(userID uuid.UUID) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(auth.WithUser(r.Context(), auth.Identity{UserID: userID, Role: auth.RoleUser})))
		})
	}
}

func serveCheckout(t *testing.T, svc Checkouter, authMW func(http.Handler) http.Handler, key, body string) *httptest.ResponseRecorder {
	t.Helper()
	r := chi.NewRouter()
	NewHandler(svc, discardLogger()).RegisterRoutes(r, authMW, nil)
	req := httptest.NewRequest(http.MethodPost, "/v1/checkout", strings.NewReader(body))
	if key != "" {
		req.Header.Set(idempotency.HeaderKey, key)
	}
	rec := httptest.NewRecorder()
	r.ServeHTTP(rec, req)
	return rec
}

func errorCode(t *testing.T, rec *httptest.ResponseRecorder) (string, map[string]string) {
	t.Helper()
	var env struct {
		Error struct {
			Code    string            `json:"code"`
			Details map[string]string `json:"details"`
		} `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &env); err != nil {
		t.Fatalf("decode error body %q: %v", rec.Body.String(), err)
	}
	return env.Error.Code, env.Error.Details
}

func TestCheckoutHandlerSuccessReturns201WithContractFields(t *testing.T) {
	userID, resvID, orderID := uuid.New(), uuid.New(), uuid.New()
	ref := "pay_abc"
	payBefore := time.Date(2026, 12, 16, 10, 15, 0, 0, time.UTC)
	svc := &stubCheckouter{result: CheckoutResult{
		OrderID: orderID, Status: StatusPendingPayment, Amount: 1_500_000, PaymentRef: &ref, PayBefore: payBefore,
	}}
	key := strings.ToUpper(uuid.NewString())

	rec := serveCheckout(t, svc, withIdentity(userID), key, `{"reservation_id":"`+resvID.String()+`"}`)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status = %d, body=%s", rec.Code, rec.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"order_id", "status", "amount", "payment_ref", "pay_before"} {
		if _, ok := body[field]; !ok {
			t.Fatalf("response missing %q: %s", field, rec.Body.String())
		}
	}
	if body["order_id"] != orderID.String() || body["status"] != "PENDING_PAYMENT" || body["payment_ref"] != ref {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
	if svc.gotUser != userID || svc.gotResv != resvID {
		t.Fatal("handler must pass the authenticated user and the requested reservation")
	}
	if svc.gotKey != strings.ToLower(key) {
		t.Fatalf("checkout key must be the normalised Idempotency-Key, got %q", svc.gotKey)
	}
}

func TestCheckoutHandlerErrorMapping(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		status int
		code   string
	}{
		{"not found or foreign", ErrReservationNotFound, http.StatusNotFound, "NOT_FOUND"},
		{"expired", ErrReservationExpired, http.StatusGone, "RESERVATION_EXPIRED"},
		{"already checked out", ErrAlreadyCheckedOut, http.StatusConflict, "ORDER_ALREADY_EXISTS"},
		{"released", ErrReservationNotActive, http.StatusConflict, "RESERVATION_NOT_ACTIVE"},
		{"not payable", ErrOrderNotPayable, http.StatusConflict, "ORDER_NOT_PAYABLE"},
		{"internal", errBoom, http.StatusInternalServerError, "INTERNAL_ERROR"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveCheckout(t, &stubCheckouter{err: tc.err}, withIdentity(uuid.New()), uuid.NewString(),
				`{"reservation_id":"`+uuid.NewString()+`"}`)
			code, _ := errorCode(t, rec)
			if rec.Code != tc.status || code != tc.code {
				t.Fatalf("got %d %s, want %d %s", rec.Code, code, tc.status, tc.code)
			}
			if tc.status == http.StatusInternalServerError && strings.Contains(rec.Body.String(), "boom") {
				t.Fatal("internal error details must not leak")
			}
		})
	}
}

func TestCheckoutHandlerPaymentUnavailableIs502WithOrderID(t *testing.T) {
	orderID := uuid.New()
	svc := &stubCheckouter{err: &PaymentUnavailableError{OrderID: orderID, Err: payment.ErrUnavailable}}

	rec := serveCheckout(t, svc, withIdentity(uuid.New()), uuid.NewString(), `{"reservation_id":"`+uuid.NewString()+`"}`)

	code, details := errorCode(t, rec)
	if rec.Code != http.StatusBadGateway || code != "PAYMENT_GATEWAY_UNAVAILABLE" {
		t.Fatalf("got %d %s", rec.Code, code)
	}
	if details["order_id"] != orderID.String() || rec.Header().Get("Retry-After") == "" {
		t.Fatalf("502 must carry order_id and Retry-After: details=%v headers=%v", details, rec.Header())
	}
}

func TestCheckoutHandlerRequestValidation(t *testing.T) {
	cases := []struct {
		name   string
		body   string
		status int
	}{
		{"malformed json", `{"reservation_id":`, http.StatusBadRequest},
		{"unknown field", `{"reservation_id":"` + uuid.NewString() + `","total":1}`, http.StatusBadRequest},
		{"missing id", `{}`, http.StatusUnprocessableEntity},
		{"invalid uuid", `{"reservation_id":"nope"}`, http.StatusUnprocessableEntity},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &stubCheckouter{}
			rec := serveCheckout(t, svc, withIdentity(uuid.New()), uuid.NewString(), tc.body)
			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d (%s)", rec.Code, tc.status, rec.Body.String())
			}
			if svc.calls != 0 {
				t.Fatal("service must not be called for invalid requests")
			}
		})
	}
}

func TestCheckoutHandlerRequiresIdentity(t *testing.T) {
	svc := &stubCheckouter{}
	rec := serveCheckout(t, svc, nil, uuid.NewString(), `{"reservation_id":"`+uuid.NewString()+`"}`)
	if rec.Code != http.StatusUnauthorized || svc.calls != 0 {
		t.Fatalf("status = %d calls=%d, want 401 and no call", rec.Code, svc.calls)
	}
}

func TestCheckoutHandlerWithoutKeyPassesEmptyKey(t *testing.T) {
	svc := &stubCheckouter{result: CheckoutResult{OrderID: uuid.New(), Status: StatusPendingPayment}}
	rec := serveCheckout(t, svc, withIdentity(uuid.New()), "", `{"reservation_id":"`+uuid.NewString()+`"}`)
	if rec.Code != http.StatusCreated || svc.gotKey != "" {
		t.Fatalf("status=%d key=%q", rec.Code, svc.gotKey)
	}
}
