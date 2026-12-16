//go:build e2e

package e2e_test

import (
	"net/http"
	"strings"
	"testing"
)

// The dead-letter admin endpoints over the real API (W4-06) are admin only. This harness runs without RabbitMQ,
// so an admin gets 503; peek and replay against a real broker are covered by the internal/ticket and
// internal/platform/mq integration tests.
func TestDeadLetterEndpoints_AdminOnly(t *testing.T) {
	e := newEnv(t, options{})
	admin, user := e.newAdmin(), e.newUser().Token
	for _, ep := range []struct{ method, path string }{
		{http.MethodGet, "/v1/admin/dlq/order.paid.ticket"},
		{http.MethodPost, "/v1/admin/dlq/order.paid.ticket/replay"},
	} {
		url := e.api + ep.path
		e.expect(e.do(ep.method, url, "", nil, nil), http.StatusUnauthorized, ep.path+" without a token")
		e.expect(e.do(ep.method, url, user, nil, nil), http.StatusForbidden, ep.path+" as a user")
		r := e.do(ep.method, url, admin, nil, nil)
		e.expect(r, http.StatusServiceUnavailable, ep.path+" as admin without a broker")
		if !strings.Contains(string(r.Body), "BROKER_UNAVAILABLE") {
			t.Fatalf("body %s", r.Body)
		}
	}
	r := e.do(http.MethodGet, e.api+"/v1/admin/dlq/payments", admin, nil, nil)
	e.expect(r, http.StatusNotFound, "unknown queue")
	if !strings.Contains(string(r.Body), "UNKNOWN_QUEUE") {
		t.Fatalf("body %s", r.Body)
	}
}
