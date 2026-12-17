//go:build e2e

package e2e_test

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

type dashboardStats struct {
	Totals struct {
		Quota      int64  `json:"quota"`
		Sold       int64  `json:"sold"`
		HeldQty    int64  `json:"held_qty"`
		RedisStock *int64 `json:"redis_stock"`
	} `json:"totals"`
	Queue *struct {
		Waiting  int64 `json:"waiting"`
		Admitted int64 `json:"admitted"`
	} `json:"queue"`
	Orders map[string]int64 `json:"orders"`
	DLQ    struct {
		Available bool `json:"available"`
	} `json:"dlq"`
}

// stats reads the dashboard, waiting out its 1 s cache so the numbers are current.
func (e *env) stats(eventID string) dashboardStats {
	e.t.Helper()
	time.Sleep(1100 * time.Millisecond)
	r := e.do(http.MethodGet, e.api+"/v1/admin/events/"+eventID+"/stats", e.admin, nil, nil)
	e.expect(r, http.StatusOK, "stats")
	var s dashboardStats
	r.decode(e.t, &s)
	return s
}

// RIZ-36 through the real API: only admins read the stats, and the numbers follow the sale (queue → hold →
// checkout → payment). The page is served to anyone but holds no data.
func TestDashboard_StatsFollowTheSale(t *testing.T) {
	e := newEnv(t, options{})
	c := e.newCategory(10)
	ev := c.EventID.String()
	buyer := e.newUser()

	if r := e.do(http.MethodGet, e.api+"/v1/admin/events/"+ev+"/stats", buyer.Token, nil, nil); r.Code != http.StatusForbidden {
		t.Fatalf("user reads stats: %d %s", r.Code, r.Body)
	}
	if r := e.do(http.MethodGet, e.api+"/v1/admin/events/"+ev+"/stats", "", nil, nil); r.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous reads stats: %d %s", r.Code, r.Body)
	}
	page := e.do(http.MethodGet, e.api+"/admin?event="+ev, "", nil, nil)
	if page.Code != http.StatusOK || !strings.Contains(page.Header.Get("Content-Security-Policy"), "script-src 'self'") ||
		strings.Contains(string(page.Body), "Festival") {
		t.Fatalf("admin page: %d %v", page.Code, page.Header)
	}

	before := e.stats(ev)
	if before.Totals.Quota != 10 || before.Totals.Sold != 0 || before.Totals.HeldQty != 0 || before.Queue == nil || before.DLQ.Available {
		t.Fatalf("before the sale: %+v", before)
	}

	resv := e.reserve(buyer, c, 2)
	held := e.stats(ev)
	if held.Totals.HeldQty != 2 || held.Totals.RedisStock == nil || *held.Totals.RedisStock != 8 || held.Queue.Admitted != 0 {
		t.Fatalf("after a hold: %+v %+v", held.Totals, held.Queue)
	}

	co := e.mustCheckout(buyer, resv.ID)
	pending := e.stats(ev)
	if pending.Orders["PENDING_PAYMENT"] != 1 || pending.Totals.HeldQty != 0 {
		t.Fatalf("after checkout: %+v %v", pending.Totals, pending.Orders)
	}

	e.mustPay(*co.PaymentRef, "success")
	e.waitOrderStatus(co.OrderID, "PAID")
	paid := e.stats(ev)
	if paid.Orders["PAID"] != 1 || paid.Orders["PENDING_PAYMENT"] != 0 || paid.Totals.Sold != 2 || *paid.Totals.RedisStock != 8 {
		t.Fatalf("after payment: %+v %v", paid.Totals, paid.Orders)
	}
}
