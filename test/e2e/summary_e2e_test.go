//go:build e2e

package e2e_test

import (
	"net/http"
	"testing"

	"github.com/google/uuid"
)

// GET /v1/admin/events/{id}/summary over the real API (W4-05): admin only. This harness has no RabbitMQ, so the
// read model stays empty; the numbers are covered by the internal/report integration tests.
func TestSalesSummary_AdminOnly(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	e.reserve(e.newUser(), c, 1) // a held seat is not a sale; it also initialises the category's stock key
	var eventID uuid.UUID
	if err := stack.Postgres.Pool.QueryRow(e.ctx, `SELECT event_id FROM ticket_categories WHERE id = $1`, c.ID).Scan(&eventID); err != nil {
		t.Fatal(err)
	}
	url := e.api + "/v1/admin/events/" + eventID.String() + "/summary"

	r := e.do(http.MethodGet, url, e.newAdmin(), nil, nil)
	e.expect(r, http.StatusOK, "admin reads the summary")
	var body struct {
		EventID    string `json:"event_id"`
		Categories []struct {
			CategoryID  string `json:"category_id"`
			TicketsSold int64  `json:"tickets_sold"`
		} `json:"categories"`
	}
	r.decode(t, &body)
	if body.EventID != eventID.String() || len(body.Categories) != 1 || body.Categories[0].CategoryID != c.ID.String() ||
		body.Categories[0].TicketsSold != 0 {
		t.Fatalf("body %s", r.Body)
	}
	e.expect(e.do(http.MethodGet, url, e.newUser().Token, nil, nil), http.StatusForbidden, "user is not admin")
	e.expect(e.do(http.MethodGet, url, "", nil, nil), http.StatusUnauthorized, "no token")
	e.expect(e.do(http.MethodGet, e.api+"/v1/admin/events/"+uuid.NewString()+"/summary", e.newAdmin(), nil, nil),
		http.StatusNotFound, "unknown event")
}
