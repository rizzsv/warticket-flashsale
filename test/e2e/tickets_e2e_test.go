//go:build e2e

package e2e_test

import (
	"net/http"
	"testing"
)

// GET /v1/orders/{id}/tickets over the real API (W4-04). This harness runs without RabbitMQ, so no consumer
// issues tickets here: a PAID order answers 200 with an empty list. Ticket issuing itself is covered by the
// internal/ticket integration tests (PostgreSQL + RabbitMQ + Mailpit).
func TestTickets_OwnerOnly(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	buyer, other := e.newUser(), e.newUser()
	resv := e.reserve(buyer, c, 2)
	ord := e.mustCheckout(buyer, resv.ID)
	e.mustPay(*ord.PaymentRef, "success")
	e.waitOrderStatus(ord.OrderID, "PAID")

	url := e.api + "/v1/orders/" + ord.OrderID.String() + "/tickets"
	r := e.do(http.MethodGet, url, buyer.Token, nil, nil)
	e.expect(r, http.StatusOK, "buyer lists tickets")
	var body struct {
		OrderID     string           `json:"order_id"`
		OrderStatus string           `json:"order_status"`
		Tickets     []map[string]any `json:"tickets"`
	}
	r.decode(t, &body)
	if body.OrderID != ord.OrderID.String() || body.OrderStatus != "PAID" || body.Tickets == nil || len(body.Tickets) != 0 {
		t.Fatalf("body %s", r.Body)
	}
	e.expect(e.do(http.MethodGet, url, other.Token, nil, nil), http.StatusNotFound, "another user's order")
	e.expect(e.do(http.MethodGet, url, "", nil, nil), http.StatusUnauthorized, "no token")
}
