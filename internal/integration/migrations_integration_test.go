//go:build integration

package integration_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/golang-migrate/migrate/v4"
	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

// TestIntegrationMigrationsRollBackAndReapply runs on its own fresh PostgreSQL container (the shared stack is
// left untouched). It steps every migration down to version 0 and back up, and checks that 000004 keeps
// existing orders on rollback and backfills pay_before on re-apply.
func TestIntegrationMigrationsRollBackAndReapply(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	pg, err := testutil.StartPostgres(ctx) // applies every up migration
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() {
		if err := pg.Close(context.Background()); err != nil {
			t.Logf("close postgres: %v", err)
		}
	})

	m, err := testutil.NewMigrator(pg.DSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if srcErr, dbErr := m.Close(); srcErr != nil || dbErr != nil {
			t.Logf("close migrator: %v %v", srcErr, dbErr)
		}
	})

	latest, dirty, err := m.Version()
	if err != nil || dirty || latest < 4 {
		t.Fatalf("version=%d dirty=%v err=%v, want clean >= 4", latest, dirty, err)
	}

	columnExists := func(table, column string) bool {
		t.Helper()
		var n int
		if err := pg.Pool.QueryRow(ctx,
			`SELECT count(*) FROM information_schema.columns WHERE table_name = $1 AND column_name = $2`,
			table, column).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	stepTo := func(version uint) {
		t.Helper()
		if err := m.Migrate(version); err != nil && !errors.Is(err, migrate.ErrNoChange) {
			t.Fatalf("migrate to %d: %v", version, err)
		}
	}

	// Seed an order under the latest schema, then roll back to 000003.
	userID, eventID, catID, resvID, orderID := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	seed := []struct {
		q    string
		args []any
	}{
		{`INSERT INTO users (id, email, password_hash) VALUES ($1, 'm@test.local', 'x')`, []any{userID}},
		{`INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		  VALUES ($1, 'M', 'V', now() + interval '2 days', now() - interval '1 hour', now() + interval '1 day', 'PUBLISHED')`,
			[]any{eventID}},
		{`INSERT INTO ticket_categories (id, event_id, name, price_idr, quota) VALUES ($1, $2, 'C', 100, 10)`,
			[]any{catID, eventID}},
		{`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at)
		  VALUES ($1, $2, $3, $4, 1, 'CONVERTED', now())`, []any{resvID, userID, eventID, catID}},
		{`INSERT INTO orders (id, user_id, reservation_id, total_idr, pay_before, checkout_key)
		  VALUES ($1, $2, $3, 100, now() + interval '15 minutes', 'k')`, []any{orderID, userID, resvID}},
	}
	for _, st := range seed {
		if _, err := pg.Pool.Exec(ctx, st.q, st.args...); err != nil {
			t.Fatalf("seed %q: %v", st.q, err)
		}
	}

	stepTo(3)
	if columnExists("orders", "pay_before") || columnExists("orders", "checkout_key") {
		t.Fatal("000004 down must drop pay_before and checkout_key")
	}
	var orders int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM orders WHERE id = $1`, orderID).Scan(&orders); err != nil || orders != 1 {
		t.Fatalf("000004 down must keep orders: count=%d err=%v", orders, err)
	}

	stepTo(4)
	var backfilled bool
	if err := pg.Pool.QueryRow(ctx,
		`SELECT pay_before = created_at + interval '15 minutes' FROM orders WHERE id = $1`, orderID).Scan(&backfilled); err != nil || !backfilled {
		t.Fatalf("000004 up must backfill pay_before: ok=%v err=%v", backfilled, err)
	}
	var indexes int
	if err := pg.Pool.QueryRow(ctx,
		`SELECT count(*) FROM pg_indexes WHERE indexname = 'idx_orders_pending_pay_before'`).Scan(&indexes); err != nil || indexes != 1 {
		t.Fatalf("partial index missing after re-apply: %d %v", indexes, err)
	}

	// Full round trip: every down migration runs cleanly to an empty schema, then everything re-applies.
	if err := m.Down(); err != nil && !errors.Is(err, migrate.ErrNoChange) {
		t.Fatalf("migrate down to 0: %v", err)
	}
	if columnExists("orders", "id") {
		t.Fatal("orders table must not exist at version 0")
	}
	stepTo(latest)
	if !columnExists("orders", "pay_before") || !columnExists("orders", "checkout_key") {
		t.Fatal("latest schema must contain pay_before and checkout_key")
	}
	if v, dirty, err := m.Version(); err != nil || dirty || v != latest {
		t.Fatalf("final version=%d dirty=%v err=%v, want %d", v, dirty, err, latest)
	}
}
