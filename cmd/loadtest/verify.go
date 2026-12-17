package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"

	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/platform/redis"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

var errChecksFailed = errors.New("checks failed")

// CategorySnapshot is one category after the run.
type CategorySnapshot struct {
	Name       string `json:"name"`
	Quota      int64  `json:"quota"`
	Sold       int64  `json:"sold"`
	PaidQty    int64  `json:"paid_qty"`
	HeldQty    int64  `json:"held_qty"`
	PendingQty int64  `json:"pending_qty"`
	// RedisStock is nil when stock:{category} does not exist.
	RedisStock *int64 `json:"redis_stock"`
}

// Snapshot is everything verify looks at.
type Snapshot struct {
	Expected           int64              `json:"expected_sold"`
	Categories         []CategorySnapshot `json:"categories"`
	OrdersByStatus     map[string]int64   `json:"orders_by_status"`
	Tickets            int64              `json:"tickets"`
	DistinctCodes      int64              `json:"distinct_ticket_codes"`
	OrdersWrongTickets int64              `json:"paid_orders_with_wrong_ticket_count"`
	TicketsNotPaid     int64              `json:"tickets_of_unpaid_orders"`
	OutboxPending      int64              `json:"outbox_pending"`
}

// Check is one verdict.
type Check struct {
	Name   string `json:"name"`
	OK     bool   `json:"ok"`
	Detail string `json:"detail"`
}

func (s Snapshot) totals() (sold, paid, held, pending, redis int64, redisMissing int) {
	for _, c := range s.Categories {
		sold += c.Sold
		paid += c.PaidQty
		held += c.HeldQty
		pending += c.PendingQty
		if c.RedisStock == nil {
			redisMissing++
		} else {
			redis += *c.RedisStock
		}
	}
	return
}

// Evaluate turns a snapshot into the checks of RIZ-37 step 3, plus the ones that make "exactly" meaningful.
func Evaluate(s Snapshot) []Check {
	sold, paid, held, pending, redisStock, missing := s.totals()
	var oversold []string
	var redisOff []string
	for _, c := range s.Categories {
		if c.Sold > c.Quota || c.PaidQty > c.Quota || c.PaidQty+c.HeldQty+c.PendingQty > c.Quota {
			oversold = append(oversold, fmt.Sprintf("%s sold %d paid %d held %d pending %d of %d", c.Name, c.Sold,
				c.PaidQty, c.HeldQty, c.PendingQty, c.Quota))
		}
		want := c.Quota - c.Sold - c.HeldQty - c.PendingQty
		if c.RedisStock == nil || *c.RedisStock != want || *c.RedisStock < 0 {
			got := "missing"
			if c.RedisStock != nil {
				got = fmt.Sprint(*c.RedisStock)
			}
			redisOff = append(redisOff, fmt.Sprintf("%s redis %s, postgres says %d", c.Name, got, want))
		}
	}
	late := s.OrdersByStatus["PAID_AFTER_EXPIRY"]
	return []Check{
		{"tiket PAID = expected", paid == s.Expected, fmt.Sprintf("SUM(qty) order PAID = %d, expected %d", paid, s.Expected)},
		{"sold = expected", sold == s.Expected, fmt.Sprintf("SUM(sold) = %d, expected %d", sold, s.Expected)},
		{"tidak ada oversell", len(oversold) == 0, orNone(oversold)},
		{"stok Redis = PostgreSQL", len(redisOff) == 0, orNone(redisOff)},
		{"stok Redis = 0", missing == 0 && redisStock == 0, fmt.Sprintf("total %d, %d key hilang", redisStock, missing)},
		{"tidak ada tiket dobel", s.Tickets == paid && s.DistinctCodes == s.Tickets && s.OrdersWrongTickets == 0 && s.TicketsNotPaid == 0,
			fmt.Sprintf("%d tiket, %d kode unik, %d order PAID dengan jumlah tiket salah, %d tiket untuk order belum PAID",
				s.Tickets, s.DistinctCodes, s.OrdersWrongTickets, s.TicketsNotPaid)},
		{"outbox pending = 0", s.OutboxPending == 0, fmt.Sprintf("%d event belum dipublikasikan", s.OutboxPending)},
		{"tidak ada reservasi/order menggantung", held == 0 && pending == 0, fmt.Sprintf("HELD %d tiket, PENDING_PAYMENT %d tiket", held, pending)},
		{"tidak ada pembayaran terlambat", late == 0, fmt.Sprintf("%d order PAID_AFTER_EXPIRY (dibayar tanpa tiket)", late)},
	}
}

func orNone(xs []string) string {
	if len(xs) == 0 {
		return "-"
	}
	return strings.Join(xs, "; ")
}

func settled(s Snapshot) bool {
	_, paid, held, pending, _, _ := s.totals()
	return held == 0 && pending == 0 && s.OutboxPending == 0 && s.Tickets >= paid
}

func runVerify(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	runPath := fs.String("run", "loadtest/data/run.json", "run.json written by seed")
	timeout := fs.Duration("settle-timeout", 5*time.Minute, "how long to wait for holds, payments, outbox and tickets to settle")
	out := fs.String("out", "", "also write the verdict as JSON to this file")
	if err := fs.Parse(args); err != nil {
		return err
	}
	raw, err := os.ReadFile(*runPath)
	if err != nil {
		return fmt.Errorf("read %s (run make loadtest-seed first): %w", *runPath, err)
	}
	var run Run
	if err := json.Unmarshal(raw, &run); err != nil {
		return fmt.Errorf("decode %s: %w", *runPath, err)
	}
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	if err := guardDatabase(cfg.DatabaseURL); err != nil {
		return err
	}
	pool, err := postgres.New(ctx, postgres.Config{URL: cfg.DatabaseURL, MaxConns: 2, MinConns: 1,
		MaxConnLifetime: time.Hour, PingTimeout: 5 * time.Second})
	if err != nil {
		return err
	}
	defer pool.Close()
	rdb, err := redis.New(ctx, cfg.RedisURL, 5*time.Second)
	if err != nil {
		return err
	}
	defer func() {
		if cerr := rdb.Close(); cerr != nil {
			fmt.Fprintln(os.Stderr, "close redis:", cerr)
		}
	}()

	start := time.Now()
	var snap Snapshot
	for {
		if snap, err = takeSnapshot(ctx, pool, rdb, run); err != nil {
			return err
		}
		if settled(snap) || time.Since(start) > *timeout {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(2 * time.Second):
		}
	}
	checks := Evaluate(snap)
	failed := 0
	fmt.Printf("event %s, expected %d tickets; settled after %s%s\n", run.EventID, run.Expected(),
		time.Since(start).Round(time.Second), map[bool]string{true: "", false: " (timeout: checking anyway)"}[settled(snap)])
	for _, c := range snap.Categories {
		redisStock := "missing"
		if c.RedisStock != nil {
			redisStock = fmt.Sprint(*c.RedisStock)
		}
		fmt.Printf("  %-10s quota %5d  sold %5d  paid %5d  held %4d  pending %4d  redis %s\n", c.Name, c.Quota, c.Sold,
			c.PaidQty, c.HeldQty, c.PendingQty, redisStock)
	}
	fmt.Printf("  orders: %v\n", snap.OrdersByStatus)
	for _, c := range checks {
		mark := "PASS"
		if !c.OK {
			mark = "FAIL"
			failed++
		}
		fmt.Printf("%s  %-38s %s\n", mark, c.Name, c.Detail)
	}
	if *out != "" {
		raw, err := json.MarshalIndent(map[string]any{"event_id": run.EventID, "snapshot": snap, "checks": checks,
			"passed": failed == 0, "verified_at": time.Now().UTC()}, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(*out, raw, 0o600); err != nil {
			return err
		}
	}
	if failed > 0 {
		fmt.Printf("%d of %d checks FAILED\n", failed, len(checks))
		return errChecksFailed
	}
	fmt.Printf("all %d checks passed\n", len(checks))
	return nil
}

// Expected is the number of tickets the run should sell: every category's quota.
func (r Run) Expected() int64 { return r.ExpectedSold }

func takeSnapshot(ctx context.Context, pool *pgxpool.Pool, rdb *goredis.Client, run Run) (Snapshot, error) {
	ids := make([]uuid.UUID, len(run.Categories))
	for i, c := range run.Categories {
		ids[i] = c.ID
	}
	s := Snapshot{Expected: run.ExpectedSold, OrdersByStatus: map[string]int64{}}
	rows, err := pool.Query(ctx, `
		SELECT c.id, c.name, c.quota, c.sold,
		       COALESCE((SELECT sum(oi.qty) FROM order_items oi JOIN orders o ON o.id = oi.order_id
		                 WHERE oi.category_id = c.id AND o.status = 'PAID'), 0)::bigint,
		       COALESCE((SELECT sum(r.qty) FROM reservations r WHERE r.category_id = c.id AND r.status = 'HELD'), 0)::bigint,
		       COALESCE((SELECT sum(oi.qty) FROM order_items oi JOIN orders o ON o.id = oi.order_id
		                 WHERE oi.category_id = c.id AND o.status = 'PENDING_PAYMENT'), 0)::bigint
		FROM ticket_categories c WHERE c.id = ANY($1) ORDER BY c.name`, ids)
	if err != nil {
		return s, fmt.Errorf("read categories: %w", err)
	}
	for rows.Next() {
		var id uuid.UUID
		var c CategorySnapshot
		var quota, sold int32
		if err := rows.Scan(&id, &c.Name, &quota, &sold, &c.PaidQty, &c.HeldQty, &c.PendingQty); err != nil {
			rows.Close()
			return s, err
		}
		c.Quota, c.Sold = int64(quota), int64(sold)
		v, err := rdb.Get(ctx, stock.Key(id)).Int64()
		switch {
		case err == nil:
			c.RedisStock = &v
		case !errors.Is(err, goredis.Nil):
			rows.Close()
			return s, fmt.Errorf("read redis stock: %w", err)
		}
		s.Categories = append(s.Categories, c)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return s, err
	}

	statusRows, err := pool.Query(ctx, `
		SELECT o.status, count(*) FROM orders o JOIN reservations r ON r.id = o.reservation_id
		WHERE r.category_id = ANY($1) GROUP BY o.status`, ids)
	if err != nil {
		return s, fmt.Errorf("count orders: %w", err)
	}
	for statusRows.Next() {
		var st string
		var n int64
		if err := statusRows.Scan(&st, &n); err != nil {
			statusRows.Close()
			return s, err
		}
		s.OrdersByStatus[st] = n
	}
	statusRows.Close()
	if err := statusRows.Err(); err != nil {
		return s, err
	}

	err = pool.QueryRow(ctx, `
		SELECT
		  (SELECT count(*) FROM tickets WHERE category_id = ANY($1)),
		  (SELECT count(DISTINCT code) FROM tickets WHERE category_id = ANY($1)),
		  (SELECT count(*) FROM orders o JOIN order_items oi ON oi.order_id = o.id
		    WHERE oi.category_id = ANY($1) AND o.status = 'PAID'
		      AND (SELECT count(*) FROM tickets t WHERE t.order_id = o.id) <> oi.qty),
		  (SELECT count(*) FROM tickets t JOIN orders o ON o.id = t.order_id
		    WHERE t.category_id = ANY($1) AND o.status <> 'PAID'),
		  (SELECT count(*) FROM outbox_events WHERE published_at IS NULL)`, ids).
		Scan(&s.Tickets, &s.DistinctCodes, &s.OrdersWrongTickets, &s.TicketsNotPaid, &s.OutboxPending)
	if err != nil {
		return s, fmt.Errorf("count tickets and outbox: %w", err)
	}
	return s, nil
}
