package main

import (
	"net"
	"strings"
	"testing"
)

func TestGuardDatabaseOnlyAllowsTheLocalLoadTestDatabase(t *testing.T) {
	for dsn, ok := range map[string]bool{
		"postgres://warticket:loadtest@127.0.0.1:15436/warticket_loadtest?sslmode=disable": true,
		"postgres://u:p@localhost:15436/warticket_loadtest":                                true,
		"postgres://u:p@[::1]:15436/warticket_loadtest":                                    true,
		"postgres://warticket:warticket@localhost:5436/warticket?sslmode=disable":          false, // the dev database
		"postgres://u:p@db.example.com:5432/warticket_loadtest":                            false,
		"postgres://u:p@10.0.0.5:5432/warticket_loadtest":                                  false,
		"not a url %%": false,
	} {
		if err := guardDatabase(dsn); (err == nil) != ok {
			t.Errorf("guardDatabase(%q) = %v, want ok=%v", dsn, err, ok)
		}
	}
}

func TestParseCategories(t *testing.T) {
	cats, err := parseCategories(" VIP:200, Festival : 800 ")
	if err != nil || len(cats) != 2 || cats[0].Name != "VIP" || cats[0].Quota != 200 || cats[1].Name != "Festival" || cats[1].Quota != 800 {
		t.Fatalf("parseCategories = %+v, %v", cats, err)
	}
	for _, bad := range []string{"", "VIP", "VIP:0", "VIP:-1", "VIP:x", ":5", "A:1,A:2", "A:99999999999"} {
		if _, err := parseCategories(bad); err == nil {
			t.Errorf("parseCategories(%q) accepted", bad)
		}
	}
}

func TestBuyerIPsAreDistinctPrivateHosts(t *testing.T) {
	seen := map[string]bool{}
	for i := range 100_000 {
		s := buyerIP(i)
		ip := net.ParseIP(s)
		if ip == nil || !ip.IsPrivate() || strings.HasSuffix(s, ".0") || strings.HasSuffix(s, ".255") || seen[s] {
			t.Fatalf("buyer %d: %q", i, s)
		}
		seen[s] = true
	}
}

func i64(v int64) *int64 { return &v }

func good() Snapshot {
	return Snapshot{
		Expected: 1000,
		Categories: []CategorySnapshot{
			{Name: "Festival", Quota: 800, Sold: 800, PaidQty: 800, RedisStock: i64(0)},
			{Name: "VIP", Quota: 200, Sold: 200, PaidQty: 200, RedisStock: i64(0)},
		},
		OrdersByStatus: map[string]int64{"PAID": 1000},
		Tickets:        1000, DistinctCodes: 1000,
	}
}

func failed(checks []Check) []string {
	var out []string
	for _, c := range checks {
		if !c.OK {
			out = append(out, c.Name)
		}
	}
	return out
}

func TestEvaluate(t *testing.T) {
	if f := failed(Evaluate(good())); len(f) != 0 {
		t.Fatalf("a clean run fails %v", f)
	}
	if !settled(good()) {
		t.Fatal("a clean run is not settled")
	}

	cases := map[string]struct {
		mutate func(*Snapshot)
		want   []string
	}{
		// What the run without the Lua script produces: more held and sold than the quota, Redis below zero.
		"oversell": {func(s *Snapshot) {
			s.Categories[1].Sold, s.Categories[1].PaidQty, s.Categories[1].RedisStock = 213, 213, i64(-13)
			s.Tickets, s.DistinctCodes = 1013, 1013
		}, []string{"tiket PAID = expected", "sold = expected", "tidak ada oversell", "stok Redis = PostgreSQL", "stok Redis = 0"}},
		// The sold column itself runs over the quota while the paid orders do not (a counter bug).
		"sold column over quota": {func(s *Snapshot) { s.Categories[1].Sold = 201 },
			[]string{"sold = expected", "tidak ada oversell", "stok Redis = PostgreSQL"}},
		"undersold": {func(s *Snapshot) {
			s.Categories[0].Sold, s.Categories[0].PaidQty, s.Categories[0].RedisStock = 790, 790, i64(10)
			s.Tickets, s.DistinctCodes = 990, 990
		}, []string{"tiket PAID = expected", "sold = expected", "stok Redis = 0"}},
		"redis key lost":         {func(s *Snapshot) { s.Categories[0].RedisStock = nil }, []string{"stok Redis = PostgreSQL", "stok Redis = 0"}},
		"double ticket":          {func(s *Snapshot) { s.Tickets, s.OrdersWrongTickets = 1001, 1 }, []string{"tidak ada tiket dobel"}},
		"duplicate code":         {func(s *Snapshot) { s.DistinctCodes = 999 }, []string{"tidak ada tiket dobel"}},
		"ticket of unpaid order": {func(s *Snapshot) { s.TicketsNotPaid = 1 }, []string{"tidak ada tiket dobel"}},
		"outbox left":            {func(s *Snapshot) { s.OutboxPending = 3 }, []string{"outbox pending = 0"}},
		"still held": {func(s *Snapshot) {
			s.Categories[0].Sold, s.Categories[0].PaidQty, s.Categories[0].HeldQty = 799, 799, 1
			s.Tickets, s.DistinctCodes = 999, 999
		}, []string{"tiket PAID = expected", "sold = expected", "tidak ada reservasi/order menggantung"}},
		"late payment": {func(s *Snapshot) { s.OrdersByStatus["PAID_AFTER_EXPIRY"] = 1 }, []string{"tidak ada pembayaran terlambat"}},
	}
	for name, tc := range cases {
		s := good()
		s.Categories = append([]CategorySnapshot(nil), s.Categories...)
		tc.mutate(&s)
		if got := failed(Evaluate(s)); strings.Join(got, "|") != strings.Join(tc.want, "|") {
			t.Errorf("%s: failed checks %v, want %v", name, got, tc.want)
		}
	}
}
