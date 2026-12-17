//go:build e2e

package e2e_test

// W5-01 (RIZ-34): the waiting room in front of reservations, through the real API and worker.

import (
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/waitingroom"
)

// AC2: a reservation without a token, with another user's token, with an expired token or with a token for
// another event is refused with 403; a valid token works once.
func TestWaitingRoom_ReservationNeedsTheUsersOwnLiveToken(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	other := e.newCategory(10)
	buyer, stranger := e.newUser(), e.newUser()

	expectCode := func(r response, status int, code, what string) {
		t.Helper()
		if r.Code != status || r.errorCode() != code {
			t.Fatalf("%s: %d %s, want %d %s", what, r.Code, r.Body, status, code)
		}
	}
	expectCode(e.reserveWith(buyer, c, 1, ""), http.StatusForbidden, "QUEUE_TOKEN_REQUIRED", "no token")
	expectCode(e.reserveWith(buyer, c, 1, "not.a.token"), http.StatusForbidden, "QUEUE_TOKEN_INVALID", "forged token")

	strangerToken := e.admit(stranger, c.EventID)
	expectCode(e.reserveWith(buyer, c, 1, strangerToken), http.StatusForbidden, "QUEUE_TOKEN_INVALID", "another user's token")

	otherEventToken := e.admit(buyer, other.EventID)
	expectCode(e.reserveWith(buyer, c, 1, otherEventToken), http.StatusForbidden, "QUEUE_TOKEN_INVALID", "token for another event")
	// The refused attempt gave the token back: it still works for its own event.
	e.expect(e.reserveWith(buyer, other, 1, otherEventToken), http.StatusCreated, "reserve with the token of that event")

	// An expired token: signed with the API's key, as the API would have issued it, but already past exp.
	signer, err := waitingroom.NewTokenSigner(e2eJWTSecret, "warticket-api")
	if err != nil {
		t.Fatal(err)
	}
	expired, err := signer.Issue(waitingroom.Admission{ID: c.EventID.String() + ".999", UserID: buyer.ID, EventID: c.EventID,
		ExpiresAt: time.Now().Add(-time.Second)})
	if err != nil {
		t.Fatal(err)
	}
	expectCode(e.reserveWith(buyer, c, 1, expired), http.StatusForbidden, "QUEUE_TOKEN_EXPIRED", "expired token")

	token := e.admit(buyer, c.EventID)
	r := e.reserveWith(buyer, c, 1, token)
	e.expect(r, http.StatusCreated, "reserve with own token")
	var resv reservationBody
	r.decode(t, &resv)
	if r := e.do(http.MethodDelete, e.api+"/v1/reservations/"+resv.ID.String(), buyer.Token, nil, nil); r.Code != http.StatusOK {
		t.Fatalf("cancel: %d %s", r.Code, r.Body)
	}
	// One token, one successful reservation: after cancelling, the same token cannot reserve again.
	expectCode(e.reserveWith(buyer, c, 1, token), http.StatusForbidden, "QUEUE_TOKEN_USED", "token reused")

	// Joining again puts the user back in line, and the new admission works.
	e.expect(e.reserveWith(buyer, c, 1, e.admit(buyer, c.EventID)), http.StatusCreated, "reserve after joining again")
}

// AC3 and the endpoints: status before joining is 404, joining twice keeps the place, unknown events are 404,
// and only admins see or change the queue settings.
func TestWaitingRoom_JoinStatusAndAdminSettings(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	buyer := e.newUser()

	if r := e.queue(buyer, c.EventID, false); r.Code != http.StatusNotFound || r.errorCode() != "NOT_IN_QUEUE" {
		t.Fatalf("status before join: %d %s", r.Code, r.Body)
	}
	if r := e.queue(buyer, uuid.New(), true); r.Code != http.StatusNotFound {
		t.Fatalf("join unknown event: %d %s", r.Code, r.Body)
	}

	// Slow the queue down so the user stays waiting while we look.
	admin := e.admin
	path := e.api + "/v1/admin/events/" + c.EventID.String() + "/queue"
	if r := e.do(http.MethodPut, path+"/admit-rate", buyer.Token, map[string]int{"admit_rate": 1}, nil); r.Code != http.StatusForbidden {
		t.Fatalf("user sets admit rate: %d %s", r.Code, r.Body)
	}
	if r := e.do(http.MethodGet, path, buyer.Token, nil, nil); r.Code != http.StatusForbidden {
		t.Fatalf("user reads queue: %d %s", r.Code, r.Body)
	}
	if r := e.do(http.MethodPut, path+"/admit-rate", admin, map[string]int{"admit_rate": 0}, nil); r.Code != http.StatusUnprocessableEntity {
		t.Fatalf("admit rate 0: %d %s", r.Code, r.Body)
	}
	r := e.do(http.MethodPut, path+"/admit-rate", admin, map[string]int{"admit_rate": 1}, nil)
	e.expect(r, http.StatusOK, "admin sets admit rate")

	// Three users ahead of the buyer at 1/s: the buyer waits at position 4 and stays there when joining again.
	for range 3 {
		e.expect(e.queue(e.newUser(), c.EventID, true), http.StatusOK, "join")
	}
	r = e.queue(buyer, c.EventID, true)
	e.expect(r, http.StatusOK, "join")
	var first queueView
	r.decode(t, &first)
	if first.Status != "WAITING" || first.Position < 1 || first.RetryAfterSeconds < 1 || r.Header.Get("Retry-After") == "" {
		t.Fatalf("waiting view: %s (Retry-After %q)", r.Body, r.Header.Get("Retry-After"))
	}
	r = e.queue(buyer, c.EventID, true)
	var second queueView
	r.decode(t, &second)
	if second.Status == "WAITING" && second.Position > first.Position {
		t.Fatalf("second join moved the user back: %d → %d", first.Position, second.Position)
	}
	r = e.do(http.MethodGet, path, admin, nil, nil)
	e.expect(r, http.StatusOK, "admin reads queue")
	var info struct {
		AdmitRate      int  `json:"admit_rate"`
		RateOverridden bool `json:"rate_overridden"`
	}
	r.decode(t, &info)
	if info.AdmitRate != 1 || !info.RateOverridden {
		t.Fatalf("queue info: %s", r.Body)
	}

	// Speed the queue up again: the buyer is admitted from the same place and can reserve.
	e.expect(e.do(http.MethodPut, path+"/admit-rate", admin, map[string]int{"admit_rate": 1000}, nil), http.StatusOK, "admit rate")
	e.reserve(buyer, c, 1)
}

// AC4: once the last ticket is taken, users still in line see SOLD_OUT.
func TestWaitingRoom_SoldOutStopsTheQueue(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(1)
	first, late := e.newUser(), e.newUser()
	e.reserve(first, c, 1) // the only ticket; Redis stock is now 0

	admin := e.admin
	e.expect(e.do(http.MethodPut, e.api+"/v1/admin/events/"+c.EventID.String()+"/queue/admit-rate", admin,
		map[string]int{"admit_rate": 1}, nil), http.StatusOK, "admit rate")
	e.expect(e.queue(late, c.EventID, true), http.StatusOK, "late join")
	deadline := time.Now().Add(10 * time.Second)
	for {
		r := e.queue(late, c.EventID, false)
		var v queueView
		r.decode(t, &v)
		if v.Status == "SOLD_OUT" {
			if v.AdmissionToken != "" {
				t.Fatalf("sold-out view carries a token: %s", r.Body)
			}
			break
		}
		if v.Status == "ADMITTED" {
			t.Fatalf("admitted although the event is sold out: %s", r.Body)
		}
		if time.Now().After(deadline) {
			t.Fatalf("still %s after 10 s", r.Body)
		}
		time.Sleep(50 * time.Millisecond)
	}
}
