package reservation

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/platform/httpx"
)

func TestReservationHandlerHTTP(t *testing.T) {
	svc, _, _, _, _, catID, _ := newTestFixture(t, 2)
	tm, err := auth.NewTokenManager("test-secret-key-32-chars-minimum", "warticket-api", time.Hour)
	if err != nil {
		t.Fatalf("new token manager: %v", err)
	}

	user1 := uuid.New()
	user2 := uuid.New()
	tok1, _, err := tm.Issue(user1, auth.RoleUser)
	if err != nil {
		t.Fatalf("issue user1 token: %v", err)
	}
	tok2, _, err := tm.Issue(user2, auth.RoleUser)
	if err != nil {
		t.Fatalf("issue user2 token: %v", err)
	}

	log := discardResvLogger()
	r := chi.NewRouter()
	NewHandler(svc, log).RegisterRoutes(r, auth.RequireAuth(tm, log))

	// 1. Unauthenticated rejected 401
	reqUnauth := httptest.NewRequest(http.MethodPost, "/v1/reservations", strings.NewReader(`{"category_id":"`+catID.String()+`","qty":1}`))
	recUnauth := httptest.NewRecorder()
	r.ServeHTTP(recUnauth, reqUnauth)
	if recUnauth.Code != http.StatusUnauthorized {
		t.Fatalf("expected 401 without token, got %d", recUnauth.Code)
	}

	// 2. qty > 4 rejected 422
	reqQty5 := httptest.NewRequest(http.MethodPost, "/v1/reservations", strings.NewReader(`{"category_id":"`+catID.String()+`","qty":5}`))
	reqQty5.Header.Set("Authorization", "Bearer "+tok1)
	recQty5 := httptest.NewRecorder()
	r.ServeHTTP(recQty5, reqQty5)
	if recQty5.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for qty=5, got %d: %s", recQty5.Code, recQty5.Body.String())
	}

	// 3. Valid reservation 201 (uses 2 of 2 tickets)
	reqOK := httptest.NewRequest(http.MethodPost, "/v1/reservations", strings.NewReader(`{"category_id":"`+catID.String()+`","qty":2}`))
	reqOK.Header.Set("Authorization", "Bearer "+tok1)
	recOK := httptest.NewRecorder()
	r.ServeHTTP(recOK, reqOK)
	if recOK.Code != http.StatusCreated {
		t.Fatalf("expected 201, got %d: %s", recOK.Code, recOK.Body.String())
	}
	var created Detail
	if err := json.NewDecoder(recOK.Body).Decode(&created); err != nil {
		t.Fatalf("decode created reservation: %v", err)
	}
	if created.Status != StatusHeld || created.TotalIDR != 1000000 {
		t.Fatalf("unexpected reservation response: %+v", created)
	}

	// 4. Another user hits SOLD_OUT -> 409 SOLD_OUT
	reqSoldOut := httptest.NewRequest(http.MethodPost, "/v1/reservations", strings.NewReader(`{"category_id":"`+catID.String()+`","qty":1}`))
	reqSoldOut.Header.Set("Authorization", "Bearer "+tok2)
	recSoldOut := httptest.NewRecorder()
	r.ServeHTTP(recSoldOut, reqSoldOut)
	if recSoldOut.Code != http.StatusConflict {
		t.Fatalf("expected 409 SOLD_OUT, got %d: %s", recSoldOut.Code, recSoldOut.Body.String())
	}
	var errEnv httpx.ErrorEnvelope
	if err := json.NewDecoder(recSoldOut.Body).Decode(&errEnv); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if errEnv.Error.Code != "SOLD_OUT" {
		t.Fatalf("expected SOLD_OUT code, got %q", errEnv.Error.Code)
	}

	// 5. GET by non-owner -> 403
	reqOtherGet := httptest.NewRequest(http.MethodGet, "/v1/reservations/"+created.ID.String(), nil)
	reqOtherGet.Header.Set("Authorization", "Bearer "+tok2)
	recOtherGet := httptest.NewRecorder()
	r.ServeHTTP(recOtherGet, reqOtherGet)
	if recOtherGet.Code != http.StatusForbidden {
		t.Fatalf("expected 403 for non-owner GET, got %d", recOtherGet.Code)
	}

	// 6. GET by owner -> 200
	reqOwnerGet := httptest.NewRequest(http.MethodGet, "/v1/reservations/"+created.ID.String(), nil)
	reqOwnerGet.Header.Set("Authorization", "Bearer "+tok1)
	recOwnerGet := httptest.NewRecorder()
	r.ServeHTTP(recOwnerGet, reqOwnerGet)
	if recOwnerGet.Code != http.StatusOK {
		t.Fatalf("expected 200 for owner GET, got %d", recOwnerGet.Code)
	}

	// 7. DELETE by owner -> 200 RELEASED
	reqDel := httptest.NewRequest(http.MethodDelete, "/v1/reservations/"+created.ID.String(), nil)
	reqDel.Header.Set("Authorization", "Bearer "+tok1)
	recDel := httptest.NewRecorder()
	r.ServeHTTP(recDel, reqDel)
	if recDel.Code != http.StatusOK {
		t.Fatalf("expected 200 for owner DELETE, got %d: %s", recDel.Code, recDel.Body.String())
	}
	var released Detail
	if err := json.NewDecoder(recDel.Body).Decode(&released); err != nil {
		t.Fatalf("decode released reservation: %v", err)
	}
	if released.Status != StatusReleased {
		t.Fatalf("expected status RELEASED, got %s", released.Status)
	}
}
