//go:build integration

package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"sort"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/auth"
	"github.com/rizzsv/warticket-flashsale/internal/catalog"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
	"github.com/rizzsv/warticket-flashsale/internal/waitingroom"
)

var stack *testutil.Stack

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	var err error
	stack, err = testutil.StartStack(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start containers: %v\n", err)
		os.Exit(1)
	}
	code := m.Run()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Minute)
	if err := stack.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close containers: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := stack.Postgres.Pool.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

type fakeDepths struct {
	depths map[string]int
	err    error
}

func (f *fakeDepths) QueueDepths(_ context.Context, queues ...string) (map[string]int, error) {
	if f.err != nil {
		return nil, f.err
	}
	out := map[string]int{}
	for _, q := range queues {
		out[q] = f.depths[q]
	}
	return out, nil
}

type noEvents struct{}

func (noEvents) GetEventDetail(context.Context, uuid.UUID) (catalog.EventDetail, error) {
	return catalog.EventDetail{}, catalog.ErrNotFound
}

type seeded struct {
	event          uuid.UUID
	vip, festival  uuid.UUID
	users          []uuid.UUID
	newReservation func(cat uuid.UUID, qty int, status string) uuid.UUID
}

// seed creates an event with two categories (VIP quota 10, sold 3; Festival quota 5, sold 0), held and
// converted reservations, orders in every status, a read model row, two discrepancies and Redis state.
func seed(t *testing.T) seeded {
	t.Helper()
	ctx := context.Background()
	if err := stack.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	s := seeded{event: uuid.New(), vip: uuid.New(), festival: uuid.New()}
	exec(t, `INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		VALUES ($1, 'War Konser', 'GBK', $2, $3, $2, 'PUBLISHED')`, s.event, now.Add(48*time.Hour), now.Add(-time.Hour))
	exec(t, `INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold, created_at) VALUES
		($1, $3, 'VIP', 500000, 10, 3, $4), ($2, $3, 'Festival', 100000, 5, 0, $5)`,
		s.vip, s.festival, s.event, now.Add(-time.Minute), now)
	s.newReservation = func(cat uuid.UUID, qty int, status string) uuid.UUID {
		u, id := uuid.New(), uuid.New()
		s.users = append(s.users, u)
		exec(t, `INSERT INTO users (id, email, password_hash) VALUES ($1, $2, 'x')`, u, u.String()[:12]+"@example.com")
		exec(t, `INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at) VALUES ($1, $2, $3, $4, $5, $6, $7)`,
			id, u, s.event, cat, qty, status, now.Add(10*time.Minute))
		return id
	}
	s.newReservation(s.vip, 2, "HELD")
	s.newReservation(s.festival, 1, "HELD")
	s.newReservation(s.festival, 1, "EXPIRED")
	for i, st := range []string{"PAID", "PAID", "PENDING_PAYMENT", "FAILED", "EXPIRED", "PAID_AFTER_EXPIRY"} {
		resv := s.newReservation(s.vip, 1, "CONVERTED")
		exec(t, `INSERT INTO orders (id, user_id, reservation_id, total_idr, status, pay_before) VALUES ($1, $2, $3, 500000, $4, $5)`,
			uuid.New(), s.users[len(s.users)-1], resv, st, now.Add(time.Duration(i)*time.Minute))
	}
	exec(t, `INSERT INTO sales_summary (event_id, category_id, tickets_sold, revenue_idr, orders_count) VALUES ($1, $2, 2, 1000000, 2)`,
		s.event, s.vip)
	exec(t, `INSERT INTO stock_discrepancies (id, category_id, expected, actual, applied, quota, sold, held, pending_payment, action, source, detected_at)
		VALUES ($1, $2, 5, NULL, 5, 10, 3, 2, 0, 'WARMED_UP', 'startup', $3), ($4, $5, 4, 7, NULL, 5, 0, 1, 0, 'REPORTED', 'worker', $6)`,
		uuid.New(), s.vip, now.Add(-time.Hour), uuid.New(), s.festival, now.Add(-time.Minute))

	// Another event's data must not leak in.
	other, otherCat := uuid.New(), uuid.New()
	exec(t, `INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status) VALUES ($1, 'Lain', 'X', $2, $3, $2, 'PUBLISHED')`,
		other, now.Add(48*time.Hour), now.Add(-time.Hour))
	exec(t, `INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold) VALUES ($1, $2, 'Lain', 1, 99, 50)`, otherCat, other)
	exec(t, `INSERT INTO stock_discrepancies (id, category_id, expected, actual, quota, sold, held, pending_payment, action, source)
		VALUES ($1, $2, 1, 2, 99, 50, 0, 0, 'REPORTED', 'admin')`, uuid.New(), otherCat)

	rdb := stack.Redis.Client
	if err := rdb.Set(ctx, stock.Key(s.vip), 5, 0).Err(); err != nil { // Festival's key is missing on purpose
		t.Fatal(err)
	}
	store := waitingroom.NewStore(rdb)
	for range 3 {
		if _, err := store.Enter(ctx, s.event, uuid.New(), true); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.SetRate(ctx, s.event, 25); err != nil {
		t.Fatal(err)
	}
	return s
}

func newService(t *testing.T, depths DepthReader, cached bool) *Service {
	t.Helper()
	signer, err := waitingroom.NewTokenSigner("dashboard-test-secret-at-least-32-bytes!!", "warticket-api")
	if err != nil {
		t.Fatal(err)
	}
	rdb := stack.Redis.Client
	queue := waitingroom.NewService(waitingroom.NewStore(rdb), signer, noEvents{},
		waitingroom.Config{DefaultAdmitRate: 50, AdmissionTTL: time.Minute, Interval: time.Second}, quiet())
	svc := NewService(stack.Postgres.Pool, stock.NewRedisStore(rdb), queue, depths, nil, quiet())
	if cached {
		svc.cache = rdb
	}
	return svc
}

// server mounts the handler behind a test authenticator: X-Test-Role picks the caller's role, none → 401.
func server(t *testing.T, svc *Service) *httptest.Server {
	t.Helper()
	r := chi.NewRouter()
	authn := func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			role := req.Header.Get("X-Test-Role")
			if role == "" {
				http.Error(w, "unauthenticated", http.StatusUnauthorized)
				return
			}
			next.ServeHTTP(w, req.WithContext(auth.WithUser(req.Context(), auth.Identity{UserID: uuid.New(), Role: role})))
		})
	}
	NewHandler(svc, quiet()).RegisterRoutes(r, authn, auth.RequireRole(auth.RoleAdmin, quiet()))
	srv := httptest.NewServer(r)
	t.Cleanup(srv.Close)
	return srv
}

func get(t *testing.T, url, role string) (int, http.Header, []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if role != "" {
		req.Header.Set("X-Test-Role", role)
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(res.Body)
	if cerr := res.Body.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	return res.StatusCode, res.Header, body
}

func decode(t *testing.T, body []byte) Stats {
	t.Helper()
	var st Stats
	if err := json.Unmarshal(body, &st); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return st
}

func TestIntegrationStatsFromSeededData(t *testing.T) {
	s := seed(t)
	depths := &fakeDepths{depths: map[string]int{"order.paid.ticket.dlq": 2, "order.paid.report.dlq": 1}}
	srv := server(t, newService(t, depths, false))
	url := srv.URL + "/v1/admin/events/" + s.event.String() + "/stats"

	for role, want := range map[string]int{"": http.StatusUnauthorized, auth.RoleUser: http.StatusForbidden} {
		if code, _, body := get(t, url, role); code != want {
			t.Fatalf("role %q: %d %s, want %d", role, code, body, want)
		}
	}
	if code, _, _ := get(t, srv.URL+"/v1/admin/events/nope/stats", auth.RoleAdmin); code != http.StatusBadRequest {
		t.Fatalf("bad id: %d", code)
	}
	if code, _, _ := get(t, srv.URL+"/v1/admin/events/"+uuid.NewString()+"/stats", auth.RoleAdmin); code != http.StatusNotFound {
		t.Fatalf("unknown event: %d", code)
	}

	code, hdr, body := get(t, url, auth.RoleAdmin)
	if code != http.StatusOK || hdr.Get("Cache-Control") != "no-store" || hdr.Get("X-Cache") != "MISS" {
		t.Fatalf("stats: %d %v %s", code, hdr, body)
	}
	st := decode(t, body)
	if st.Event.ID != s.event || st.Event.Name != "War Konser" || st.Event.Status != "PUBLISHED" || time.Since(st.GeneratedAt) > time.Minute {
		t.Fatalf("event: %+v at %s", st.Event, st.GeneratedAt)
	}
	if len(st.Categories) != 2 {
		t.Fatalf("categories: %+v", st.Categories)
	}
	vip, fest := st.Categories[0], st.Categories[1]
	if vip.ID != s.vip || vip.Quota != 10 || vip.Sold != 3 || vip.HeldReservations != 1 || vip.HeldQty != 2 ||
		vip.RedisStock == nil || *vip.RedisStock != 5 || vip.SummaryTicketsSold != 2 || vip.SummaryRevenueIDR != 1_000_000 {
		t.Fatalf("VIP: %+v", vip)
	}
	if fest.ID != s.festival || fest.HeldReservations != 1 || fest.HeldQty != 1 || fest.RedisStock != nil || fest.SummaryTicketsSold != 0 {
		t.Fatalf("Festival: %+v", fest)
	}
	if st.Totals.Quota != 15 || st.Totals.Sold != 3 || st.Totals.HeldQty != 3 || st.Totals.RedisStock == nil || *st.Totals.RedisStock != 5 {
		t.Fatalf("totals: %+v", st.Totals)
	}
	wantOrders := map[string]int64{"PENDING_PAYMENT": 1, "PAID": 2, "FAILED": 1, "EXPIRED": 1, "PAID_AFTER_EXPIRY": 1}
	if fmt.Sprint(st.Orders) != fmt.Sprint(wantOrders) {
		t.Fatalf("orders: %v, want %v", st.Orders, wantOrders)
	}
	if st.Queue == nil || st.Queue.Waiting != 3 || st.Queue.Admitted != 0 || st.Queue.AdmitRate != 25 || !st.Queue.RateOverridden {
		t.Fatalf("queue: %+v", st.Queue)
	}
	if !st.DLQ.Available || st.DLQ.Total != 3 || len(st.DLQ.Queues) != 4 || st.DLQ.Queues["order.paid.ticket.dlq"] != 2 {
		t.Fatalf("dlq: %+v", st.DLQ)
	}
	d := st.LatestDiscrepancy
	if d == nil || d.CategoryID != s.festival || d.Action != "REPORTED" || d.Expected != 4 || d.Actual == nil || *d.Actual != 7 || d.Applied != nil {
		t.Fatalf("latest discrepancy: %+v", d)
	}
	if len(st.Warnings) != 1 || st.Warnings[0] != "redis stock missing for category "+s.festival.String() {
		t.Fatalf("warnings: %q", st.Warnings)
	}

	// An event without orders still lists every status, at 0, so the page shows the full set.
	quiet := uuid.New()
	exec(t, `INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status) VALUES ($1, 'Sepi', 'X', now() + interval '2 days', now(), now() + interval '1 day', 'PUBLISHED')`, quiet)
	_, _, body = get(t, srv.URL+"/v1/admin/events/"+quiet.String()+"/stats", auth.RoleAdmin)
	empty := decode(t, body)
	zero := map[string]int64{"PENDING_PAYMENT": 0, "PAID": 0, "FAILED": 0, "EXPIRED": 0, "PAID_AFTER_EXPIRY": 0}
	if fmt.Sprint(empty.Orders) != fmt.Sprint(zero) || len(empty.Categories) != 0 || empty.LatestDiscrepancy != nil ||
		empty.Totals.RedisStock != nil {
		t.Fatalf("event without sales: %+v", empty)
	}

	// Broker down or absent: the rest is still served.
	depths.err = errors.New("dial tcp: connection refused")
	_, _, body = get(t, url, auth.RoleAdmin)
	if st := decode(t, body); st.DLQ.Available || st.DLQ.Total != 0 || !contains(st.Warnings, "dead-letter queues unavailable") {
		t.Fatalf("broker down: %+v %q", st.DLQ, st.Warnings)
	}
	_, _, body = get(t, server(t, newService(t, nil, false)).URL+"/v1/admin/events/"+s.event.String()+"/stats", auth.RoleAdmin)
	if st := decode(t, body); st.DLQ.Available || !contains(st.Warnings, "message broker not configured") {
		t.Fatalf("no broker: %+v %q", st.DLQ, st.Warnings)
	}
}

func contains(xs []string, x string) bool {
	for _, s := range xs {
		if s == x {
			return true
		}
	}
	return false
}

// RIZ-36 step 4 and AC1: stats are served from Redis for one second, then recomputed with what changed.
func TestIntegrationStatsCachedForOneSecondThenMove(t *testing.T) {
	s := seed(t)
	srv := server(t, newService(t, &fakeDepths{}, true))
	url := srv.URL + "/v1/admin/events/" + s.event.String() + "/stats"

	_, hdr, first := get(t, url, auth.RoleAdmin)
	if hdr.Get("X-Cache") != "MISS" {
		t.Fatalf("first read: %v", hdr)
	}
	ttl, err := stack.Redis.Client.PTTL(context.Background(), cacheKey(s.event)).Result()
	if err != nil || ttl <= 0 || ttl > CacheTTL {
		t.Fatalf("cache TTL %s, %v", ttl, err)
	}
	// A sale happens: one more held reservation, a ticket sold, Redis stock down, a user joins the queue.
	s.newReservation(s.festival, 2, "HELD")
	exec(t, `UPDATE ticket_categories SET sold = sold + 1 WHERE id = $1`, s.vip)
	if err := stack.Redis.Client.DecrBy(context.Background(), stock.Key(s.vip), 3).Err(); err != nil {
		t.Fatal(err)
	}
	if _, err := waitingroom.NewStore(stack.Redis.Client).Enter(context.Background(), s.event, uuid.New(), true); err != nil {
		t.Fatal(err)
	}
	_, hdr, second := get(t, url, auth.RoleAdmin)
	if hdr.Get("X-Cache") != "HIT" || string(second) != string(first) {
		t.Fatalf("within the TTL: %v, same body %v", hdr, string(second) == string(first))
	}
	time.Sleep(CacheTTL + 100*time.Millisecond)
	_, hdr, third := get(t, url, auth.RoleAdmin)
	st := decode(t, third)
	if hdr.Get("X-Cache") != "MISS" || st.Totals.HeldQty != 5 || st.Totals.Sold != 4 || *st.Totals.RedisStock != 2 ||
		st.Queue.Waiting != 4 {
		t.Fatalf("after the TTL: %v %+v %+v", hdr, st.Totals, st.Queue)
	}
}

// RIZ-36 AC3: GET stats p95 < 50 ms. Measured over HTTP against the test containers, both computed every time
// (no cache: the worst case, once a second in production) and as served (cache on).
func TestIntegrationStatsLatency(t *testing.T) {
	s := seed(t)
	for i := range 200 { // a busier event than the seed: 200 more held reservations
		s.newReservation([]uuid.UUID{s.vip, s.festival}[i%2], 1, "HELD")
	}
	for _, tc := range []struct {
		name   string
		cached bool
	}{{"computed", false}, {"cached", true}} {
		srv := server(t, newService(t, &fakeDepths{}, tc.cached))
		url := srv.URL + "/v1/admin/events/" + s.event.String() + "/stats"
		for range 20 { // warm up connections and plans
			get(t, url, auth.RoleAdmin)
		}
		samples := make([]time.Duration, 0, 300)
		for range 300 {
			start := time.Now()
			if code, _, body := get(t, url, auth.RoleAdmin); code != http.StatusOK {
				t.Fatalf("%d %s", code, body)
			}
			samples = append(samples, time.Since(start))
		}
		sort.Slice(samples, func(i, j int) bool { return samples[i] < samples[j] })
		p50, p95, p99 := samples[len(samples)/2], samples[len(samples)*95/100], samples[len(samples)*99/100]
		t.Logf("%s: p50 %s, p95 %s, p99 %s, max %s over %d requests", tc.name, p50.Round(10*time.Microsecond),
			p95.Round(10*time.Microsecond), p99.Round(10*time.Microsecond), samples[len(samples)-1].Round(10*time.Microsecond), len(samples))
		if p95 >= 50*time.Millisecond {
			t.Errorf("%s: p95 %s, RIZ-36 requires < 50 ms", tc.name, p95)
		}
	}
}
