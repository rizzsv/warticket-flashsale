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
// left untouched). It steps every migration down to version 0 and back up, checks that 000004 keeps existing
// orders on rollback and backfills pay_before on re-apply, and that 000005 refuses to roll back over an order
// that still needs a refund decision (PAID_AFTER_EXPIRY) without changing anything, that 000006 rolls back
// and re-applies on its own, that 000007 (outbox order-event rules) rolls back and re-applies, and that 000008
// (relay bookkeeping) drops and restores attempts/last_error without touching outbox rows.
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
	if err != nil || dirty || latest < 10 {
		t.Fatalf("version=%d dirty=%v err=%v, want clean >= 10", latest, dirty, err)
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

	tableExists := func(table string) bool {
		t.Helper()
		var ok bool
		if err := pg.Pool.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&ok); err != nil {
			t.Fatal(err)
		}
		return ok
	}

	indexExists := func(name string) bool {
		t.Helper()
		var n int
		if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM pg_indexes WHERE indexname = $1`, name).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n == 1
	}
	insertOrderEvent := func(eventType string) error {
		_, err := pg.Pool.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
			VALUES ($1, 'order', $2, $3, '{"version": 1}')`, uuid.New(), orderID, eventType)
		return err
	}

	// 000010: sales_summary. Up backfills PAID orders that have no order.paid outbox row (paid before W4-02)
	// and leaves out those that do (the report consumer counts them); down drops the table.
	stepTo(10)
	stepTo(9)
	if tableExists("sales_summary") {
		t.Fatal("000010 down must drop sales_summary")
	}
	legacyResv, legacyOrder, eventResv, eventOrder := uuid.New(), uuid.New(), uuid.New(), uuid.New()
	for _, st := range []struct {
		q    string
		args []any
	}{
		{`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at)
		  VALUES ($1, $2, $3, $4, 2, 'CONVERTED', now()), ($5, $2, $3, $4, 3, 'CONVERTED', now())`,
			[]any{legacyResv, userID, eventID, catID, eventResv}},
		{`INSERT INTO orders (id, user_id, reservation_id, total_idr, status, payment_ref, pay_before, paid_at)
		  VALUES ($1, $2, $3, 200, 'PAID', 'ref-legacy', now(), now()), ($4, $2, $5, 300, 'PAID', 'ref-event', now(), now())`,
			[]any{legacyOrder, userID, legacyResv, eventOrder, eventResv}},
		{`INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr)
		  VALUES ($1, $2, $3, 2, 100), ($4, $5, $3, 3, 100)`, []any{uuid.New(), legacyOrder, catID, uuid.New(), eventOrder}},
		{`INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
		  VALUES ($1, 'order', $2, 'order.paid', '{"version": 1}')`, []any{uuid.New(), eventOrder}},
	} {
		if _, err := pg.Pool.Exec(ctx, st.q, st.args...); err != nil {
			t.Fatalf("seed for 000010: %v", err)
		}
	}
	stepTo(10)
	var sTickets, sRevenue, sOrders int64
	if err := pg.Pool.QueryRow(ctx, `SELECT tickets_sold, revenue_idr, orders_count FROM sales_summary
		WHERE event_id = $1 AND category_id = $2`, eventID, catID).Scan(&sTickets, &sRevenue, &sOrders); err != nil ||
		sTickets != 2 || sRevenue != 200 || sOrders != 1 {
		t.Fatalf("000010 backfill: %d tickets, %d IDR, %d orders, err %v; want only the legacy order (2, 200, 1)",
			sTickets, sRevenue, sOrders, err)
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM sales_summary`); err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{`DELETE FROM outbox_events WHERE aggregate_id = $1 OR aggregate_id = $2`,
		`DELETE FROM order_items WHERE order_id IN ($1, $2)`, `DELETE FROM orders WHERE id IN ($1, $2)`} {
		if _, err := pg.Pool.Exec(ctx, q, legacyOrder, eventOrder); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM reservations WHERE id IN ($1, $2)`, legacyResv, eventResv); err != nil {
		t.Fatal(err)
	}

	// 000009: ticket tables and orders.confirmed_at. Down drops them; the orders themselves stay.
	stepTo(9)
	for _, tbl := range []string{"processed_messages", "tickets", "ticket_emails"} {
		if !tableExists(tbl) {
			t.Fatalf("000009 must create %s", tbl)
		}
	}
	if !columnExists("orders", "confirmed_at") || !indexExists("uq_tickets_code") || !indexExists("uq_tickets_order_seq") {
		t.Fatal("000009 must add orders.confirmed_at, uq_tickets_code and uq_tickets_order_seq")
	}
	stepTo(8)
	if tableExists("processed_messages") || tableExists("tickets") || tableExists("ticket_emails") ||
		columnExists("orders", "confirmed_at") {
		t.Fatal("000009 down must drop the ticket tables and orders.confirmed_at")
	}
	stepTo(9)

	// 000008: relay bookkeeping columns. Down drops them and keeps the rows; up restores them with defaults.
	stepTo(8)
	relayRow := uuid.New()
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload, attempts, last_error)
		VALUES ($1, 'test', $2, 'x', '{}', 2, 'boom')`, relayRow, uuid.New()); err != nil {
		t.Fatalf("insert relay row: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE outbox_events SET attempts = -1 WHERE id = $1`, relayRow); err == nil {
		t.Fatal("negative attempts must violate chk_outbox_events_attempts")
	}
	stepTo(7)
	if columnExists("outbox_events", "attempts") || columnExists("outbox_events", "last_error") ||
		indexExists("idx_outbox_events_published_at") {
		t.Fatal("000008 down must drop attempts, last_error and idx_outbox_events_published_at")
	}
	stepTo(8)
	var attempts int
	var lastError *string
	if err := pg.Pool.QueryRow(ctx, `SELECT attempts, last_error FROM outbox_events WHERE id = $1`, relayRow).
		Scan(&attempts, &lastError); err != nil || attempts != 0 || lastError != nil {
		t.Fatalf("000008 re-apply must keep the row with default bookkeeping: %d %v %v", attempts, lastError, err)
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM outbox_events WHERE id = $1`, relayRow); err != nil {
		t.Fatal(err)
	}

	// 000007: one event per type per order, object payloads. Down keeps the outbox rows and lifts both rules.
	stepTo(7)
	if err := insertOrderEvent("order.created"); err != nil {
		t.Fatalf("insert order event: %v", err)
	}
	if err := insertOrderEvent("order.created"); err == nil {
		t.Fatal("a second order.created for one order must violate uq_outbox_events_order_event")
	}
	stepTo(6)
	if indexExists("uq_outbox_events_order_event") {
		t.Fatal("000007 down must drop uq_outbox_events_order_event")
	}
	var outboxRows int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE aggregate_id = $1`, orderID).Scan(&outboxRows); err != nil || outboxRows != 1 {
		t.Fatalf("000007 down must keep outbox rows: %d %v", outboxRows, err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'order', $2, 'legacy', '[1]')`, uuid.New(), orderID); err != nil {
		t.Fatalf("at 000006 a non-object payload is allowed: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM outbox_events WHERE event_type = 'legacy'`); err != nil {
		t.Fatal(err)
	}
	stepTo(7)
	if !indexExists("uq_outbox_events_order_event") {
		t.Fatal("000007 re-apply must recreate uq_outbox_events_order_event")
	}
	if _, err := pg.Pool.Exec(ctx, `DELETE FROM outbox_events WHERE aggregate_id = $1`, orderID); err != nil {
		t.Fatal(err)
	}

	// 000006: the reconciliation audit table rolls back on its own and comes back empty.
	stepTo(6)
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO stock_discrepancies
		(id, category_id, expected, actual, applied, quota, sold, held, pending_payment, action, source)
		VALUES ($1, $2, 9, 12, NULL, 10, 0, 1, 0, 'REPORTED', 'worker')`, uuid.New(), catID); err != nil {
		t.Fatalf("insert stock discrepancy: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO stock_discrepancies
		(id, category_id, expected, actual, applied, quota, sold, held, pending_payment, action, source)
		VALUES ($1, $2, 9, 12, NULL, 10, 0, 1, 0, 'GUESSED', 'worker')`, uuid.New(), catID); err == nil {
		t.Fatal("unknown action must violate chk_stock_discrepancies_action")
	}
	stepTo(5)
	if tableExists("stock_discrepancies") {
		t.Fatal("000006 down must drop stock_discrepancies")
	}
	var categories int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM ticket_categories WHERE id = $1`, catID).Scan(&categories); err != nil || categories != 1 {
		t.Fatalf("000006 down must keep categories: %d %v", categories, err)
	}
	stepTo(6)
	if !tableExists("stock_discrepancies") {
		t.Fatal("000006 re-apply must recreate stock_discrepancies")
	}

	// 000005: a late payment under the latest schema blocks rollback, and the failed rollback changes nothing.
	stepTo(5)
	if _, err := pg.Pool.Exec(ctx, `UPDATE orders SET status = 'PAID_AFTER_EXPIRY', paid_at = now() WHERE id = $1`, orderID); err != nil {
		t.Fatalf("000005 must allow PAID_AFTER_EXPIRY: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO processed_webhooks (event_id, payment_ref, order_id, event_status, outcome)
		VALUES ('evt_m', 'pay_m', $1, 'PAID', 'PAID_AFTER_EXPIRY')`, orderID); err != nil {
		t.Fatalf("insert processed webhook: %v", err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO processed_webhooks (event_id, payment_ref, order_id, event_status, outcome)
		VALUES ('evt_bad', 'pay_m', $1, 'PAID', 'SOMETHING')`, orderID); err == nil {
		t.Fatal("unknown outcome must violate chk_processed_webhooks_outcome")
	}
	if err := m.Migrate(4); err == nil {
		t.Fatal("000005 down must refuse while an order is PAID_AFTER_EXPIRY")
	}
	if !tableExists("processed_webhooks") || !columnExists("orders", "paid_at") {
		t.Fatal("a refused 000005 rollback must leave the schema unchanged")
	}
	// The operator resolves the refund, clears the failed attempt and retries.
	if _, err := pg.Pool.Exec(ctx, `UPDATE orders SET status = 'EXPIRED' WHERE id = $1`, orderID); err != nil {
		t.Fatal(err)
	}
	if err := m.Force(5); err != nil { // the refused 5→4 attempt left version 5 dirty
		t.Fatal(err)
	}
	stepTo(4)
	if tableExists("processed_webhooks") || columnExists("orders", "paid_at") {
		t.Fatal("000005 down must drop processed_webhooks and paid_at")
	}
	if _, err := pg.Pool.Exec(ctx, `UPDATE orders SET status = 'PAID_AFTER_EXPIRY' WHERE id = $1`, orderID); err == nil {
		t.Fatal("at 000004 PAID_AFTER_EXPIRY must be rejected again")
	}
	stepTo(5)
	if !tableExists("processed_webhooks") || !columnExists("orders", "paid_at") {
		t.Fatal("000005 re-apply must recreate processed_webhooks and paid_at")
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
	if !columnExists("orders", "pay_before") || !columnExists("orders", "checkout_key") ||
		!columnExists("orders", "paid_at") || !tableExists("processed_webhooks") || !tableExists("stock_discrepancies") ||
		!indexExists("uq_outbox_events_order_event") || !columnExists("outbox_events", "attempts") ||
		!tableExists("tickets") || !columnExists("orders", "confirmed_at") || !tableExists("sales_summary") {
		t.Fatal("latest schema must contain pay_before, checkout_key, paid_at, processed_webhooks, stock_discrepancies and the outbox rules")
	}
	if v, dirty, err := m.Version(); err != nil || dirty || v != latest {
		t.Fatalf("final version=%d dirty=%v err=%v, want %d", v, dirty, err, latest)
	}
}
