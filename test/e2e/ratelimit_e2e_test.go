//go:build e2e

package e2e_test

import (
	"net/http"
	"strconv"
	"testing"
)

// RIZ-35 AC1 through the real API: the 6th reservation request of one user within a minute is refused with 429
// and Retry-After, before the admission token is looked at, while another user is unaffected. Joining a waiting
// room and reading the catalog are limited per client IP: different users on one IP share the bucket.
func TestRateLimit_ReservationPerUserJoinAndCatalogPerIP(t *testing.T) {
	e := newEnv(t, options{env: map[string]string{
		"RATE_LIMIT_RESERVATION": "5/1m", // the default, stated for the reader
		"RATE_LIMIT_QUEUE_JOIN":  "3/1m",
		"RATE_LIMIT_CATALOG":     "4/1m",
	}})
	c := e.newCategory(10)
	buyer, other := e.newUser(), e.newUser()

	token := e.admit(buyer, c.EventID) // join 1 of 3 on this IP
	r := e.reserveWith(buyer, c, 1, token)
	e.expect(r, http.StatusCreated, "reservation 1")
	if r.Header.Get("RateLimit-Limit") != "5" || r.Header.Get("RateLimit-Remaining") != "4" {
		t.Fatalf("rate limit headers on success: %v", r.Header)
	}
	for i := 2; i <= 5; i++ { // refused by the waiting room, but each still counts
		if r := e.reserveWith(buyer, c, 1, ""); r.Code != http.StatusForbidden {
			t.Fatalf("reservation %d: %d %s", i, r.Code, r.Body)
		}
	}
	r = e.reserveWith(buyer, c, 1, token)
	retry, err := strconv.Atoi(r.Header.Get("Retry-After"))
	if r.Code != http.StatusTooManyRequests || r.errorCode() != "RATE_LIMITED" || err != nil || retry < 1 || retry > 12 ||
		r.Header.Get("RateLimit-Remaining") != "0" {
		t.Fatalf("6th reservation in a minute: %d %v %s", r.Code, r.Header, r.Body)
	}
	if r := e.reserveWith(other, c, 1, ""); r.Code != http.StatusForbidden {
		t.Fatalf("another user is limited separately: %d %s", r.Code, r.Body)
	}

	// Join: 3 per minute per IP. The buyer's join above was the first.
	for i, u := range []user{other, e.newUser()} {
		e.expect(e.queue(u, c.EventID, true), http.StatusOK, "join "+strconv.Itoa(i+2))
	}
	if r := e.queue(e.newUser(), c.EventID, true); r.Code != http.StatusTooManyRequests || r.Header.Get("Retry-After") == "" {
		t.Fatalf("4th join from one IP: %d %v %s", r.Code, r.Header, r.Body)
	}
	if r := e.queue(other, c.EventID, false); r.Code != http.StatusOK {
		t.Fatalf("queue status is not limited: %d %s", r.Code, r.Body)
	}

	// Catalog: 4 per minute per IP, logged in or not.
	for i := range 4 {
		e.expect(e.do(http.MethodGet, e.api+"/v1/events", "", nil, nil), http.StatusOK, "catalog "+strconv.Itoa(i+1))
	}
	if r := e.do(http.MethodGet, e.api+"/v1/events/"+c.EventID.String(), buyer.Token, nil, nil); r.Code != http.StatusTooManyRequests {
		t.Fatalf("5th catalog read from one IP: %d %s", r.Code, r.Body)
	}
	// The buyer's reservation is still there to cancel; the stock invariant is checked at cleanup.
}
