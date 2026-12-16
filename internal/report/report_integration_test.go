//go:build integration

package report_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/report"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var (
	pg     *testutil.PostgresEnv
	broker *testutil.RabbitMQEnv
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	var err error
	if pg, err = testutil.StartPostgres(ctx); err == nil {
		broker, err = testutil.StartRabbitMQ(ctx)
	}
	cancel()
	code := 1
	if err != nil {
		fmt.Fprintf(os.Stderr, "start containers: %v\n", err)
	} else {
		code = m.Run()
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := broker.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close rabbitmq: %v\n", err)
	}
	if err := pg.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close postgres: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := pg.Pool.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
}

type catalog struct {
	eventIDs   []uuid.UUID
	categories []category
}

type category struct {
	id, eventID uuid.UUID
	name        string
	price       int64
}

// seedCatalog creates two events with three categories in total.
func seedCatalog(t *testing.T) catalog {
	t.Helper()
	var c catalog
	now := time.Now().UTC()
	for i := range 2 {
		ev := uuid.New()
		c.eventIDs = append(c.eventIDs, ev)
		exec(t, `INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
			VALUES ($1, $2, 'GBK', $3, $4, $3, 'PUBLISHED')`, ev, fmt.Sprintf("Event %d", i), now.Add(48*time.Hour), now.Add(-time.Hour))
	}
	for i, ev := range []uuid.UUID{c.eventIDs[0], c.eventIDs[0], c.eventIDs[1]} {
		cat := category{id: uuid.New(), eventID: ev, name: fmt.Sprintf("CAT %d", i), price: int64(100_000 * (i + 1))}
		exec(t, `INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold) VALUES ($1, $2, $3, $4, 10000, 0)`,
			cat.id, ev, cat.name, cat.price)
		c.categories = append(c.categories, cat)
	}
	return c
}

// payOrder creates a PAID order with its order.paid outbox row, as the webhook does, and returns the payload.
func payOrder(t *testing.T, cat category, qty int32, status string) order.PaidEvent {
	t.Helper()
	ctx := context.Background()
	userID, resvID, orderID := uuid.New(), uuid.New(), uuid.New()
	now := time.Now().UTC()
	p := order.PaidEvent{Version: order.EventVersion, OrderID: orderID, UserID: userID, UserEmail: userID.String()[:8] + "@example.com",
		Items: []order.EventItem{{EventID: cat.eventID, EventName: "x", CategoryID: cat.id, CategoryName: cat.name, Qty: qty,
			UnitPriceIDR: cat.price}},
		AmountIDR: int64(qty) * cat.price, PaymentRef: "pay_" + orderID.String()[:8], PaidAt: now}
	err := postgres.WithTx(ctx, pg.Pool, func(tx pgx.Tx) error {
		for _, s := range []struct {
			q    string
			args []any
		}{
			{`INSERT INTO users (id, email, password_hash) VALUES ($1, $2, 'x')`, []any{userID, p.UserEmail}},
			{`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at) VALUES ($1, $2, $3, $4, $5, 'CONVERTED', $6)`,
				[]any{resvID, userID, cat.eventID, cat.id, qty, now.Add(10 * time.Minute)}},
			{`INSERT INTO orders (id, user_id, reservation_id, total_idr, status, payment_ref, pay_before, paid_at)
			  VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`, []any{orderID, userID, resvID, p.AmountIDR, status, p.PaymentRef, now.Add(time.Hour), now}},
			{`INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr) VALUES ($1, $2, $3, $4, $5)`,
				[]any{uuid.New(), orderID, cat.id, qty, cat.price}},
		} {
			if _, err := tx.Exec(ctx, s.q, s.args...); err != nil {
				return err
			}
		}
		if status != "PAID" {
			return nil
		}
		return outbox.Add(ctx, tx, outbox.Event{AggregateType: order.AggregateOrder, AggregateID: orderID, Type: order.EventOrderPaid, Payload: p})
	})
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func compare(t *testing.T) report.Comparison {
	t.Helper()
	c, err := report.NewStore(pg.Pool).Compare(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(50 * time.Millisecond) // polling external state with a deadline
	}
}

func count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	if err := pg.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// AC1 + AC2 (W4-05), end to end: 100 paid orders go outbox → relay → RabbitMQ → report consumer, every message
// is also published a second time (redelivery), and the read model equals a direct count over the orders.
func TestIntegrationHundredPaidOrdersThroughThePipelineMatchTheOrders(t *testing.T) {
	if err := pg.TruncateAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	cat := seedCatalog(t)
	// A fixed, uneven mix: categories rotate every order, quantities 1..4 on a different period.
	for i := int32(0); i < 100; i++ {
		payOrder(t, cat.categories[i%3], 1+(i*7)%4, "PAID")
	}
	for range 5 { // orders that must not count
		payOrder(t, cat.categories[0], 2, "FAILED")
	}

	client, err := mq.New(mq.Config{URL: broker.URL, Exchange: messaging.ExchangeOrders, MinBackoff: 50 * time.Millisecond,
		MaxBackoff: time.Second}, messaging.Topology(messaging.DefaultRetryDelays), quiet())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	defer func() {
		cancel()
		wg.Wait()
	}()
	reporter := report.NewReporter(pg.Pool, quiet())
	var acks atomic.Int64
	duplicate := func(ctx context.Context, d mq.Delivery) error {
		if !d.Redelivered && d.Headers["x-test-duplicate"] == nil {
			// Publish the same message again (same id and body): a redelivery the consumer must absorb.
			if err := client.PublishMessage(ctx, messaging.ExchangeOrders, order.EventOrderPaid, mq.Message{
				ID: d.MessageID, Type: d.Type, Body: d.Body, Headers: map[string]any{"x-test-duplicate": true}}); err != nil {
				return err
			}
		}
		err := reporter.Handle(ctx, d)
		if err == nil {
			acks.Add(1)
		}
		return err
	}
	relay := outbox.NewRelay(pg.Pool, client, outbox.RelayConfig{PollInterval: 50 * time.Millisecond}, quiet())
	for _, run := range []func(){
		func() { client.Run(ctx) },
		func() { relay.Run(ctx) },
		func() { client.Consume(ctx, messaging.QueueOrderPaidReport, duplicate) },
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run()
		}()
	}
	waitUntil(t, time.Minute, "200 deliveries (100 messages, each twice) handled", func() bool { return acks.Load() == 200 })

	if n := count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1`, report.Consumer); n != 100 {
		t.Fatalf("%d processed messages, want 100", n)
	}
	cmp := compare(t)
	if len(cmp.Mismatches) != 0 || cmp.Rows != 3 {
		t.Fatalf("read model differs from orders: %+v", cmp)
	}
	var tickets, revenue, orders int64
	if err := pg.Pool.QueryRow(context.Background(), `SELECT sum(tickets_sold), sum(revenue_idr), sum(orders_count) FROM sales_summary`).
		Scan(&tickets, &revenue, &orders); err != nil {
		t.Fatal(err)
	}
	var wantTickets, wantRevenue int64
	if err := pg.Pool.QueryRow(context.Background(), `SELECT sum(oi.qty), sum(oi.qty::bigint * oi.unit_price_idr)
		FROM orders o JOIN order_items oi ON oi.order_id = o.id WHERE o.status = 'PAID'`).Scan(&wantTickets, &wantRevenue); err != nil {
		t.Fatal(err)
	}
	if orders != 100 || tickets != wantTickets || revenue != wantRevenue {
		t.Fatalf("summary %d orders / %d tickets / %d IDR, want 100 / %d / %d", orders, tickets, revenue, wantTickets, wantRevenue)
	}
	t.Logf("100 orders, %d tickets, Rp%d, 200 deliveries", tickets, revenue)

	// The admin read: per category, zero for nothing, totals add up.
	s, err := report.NewStore(pg.Pool).EventSummary(context.Background(), cat.eventIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	if len(s.Categories) != 2 || s.TicketsSold != s.Categories[0].TicketsSold+s.Categories[1].TicketsSold || s.Categories[0].UpdatedAt == nil {
		t.Fatalf("event summary %+v", s)
	}
}

// Testing (W4-05): duplicate messages, handled one after another and at the same time, change nothing.
func TestIntegrationDuplicateMessagesAddOnce(t *testing.T) {
	if err := pg.TruncateAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	cat := seedCatalog(t)
	p := payOrder(t, cat.categories[1], 3, "PAID")
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.NewString()
	body, err := json.Marshal(mq.Envelope{ID: id, Type: order.EventOrderPaid, OccurredAt: time.Now().UTC(), Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	d := mq.Delivery{MessageID: id, Type: order.EventOrderPaid, Body: body}
	reporter := report.NewReporter(pg.Pool, quiet())
	var wg sync.WaitGroup
	errs := make(chan error, 10)
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- reporter.Handle(context.Background(), d)
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		if err := reporter.Handle(context.Background(), d); err != nil {
			t.Fatal(err)
		}
	}
	var tickets, revenue, orders int64
	if err := pg.Pool.QueryRow(context.Background(), `SELECT tickets_sold, revenue_idr, orders_count FROM sales_summary
		WHERE event_id = $1 AND category_id = $2`, cat.categories[1].eventID, cat.categories[1].id).Scan(&tickets, &revenue, &orders); err != nil {
		t.Fatal(err)
	}
	if tickets != 3 || revenue != 3*cat.categories[1].price || orders != 1 {
		t.Fatalf("after 13 deliveries: %d tickets, %d IDR, %d orders; want 3, %d, 1", tickets, revenue, orders, 3*cat.categories[1].price)
	}
	if c := compare(t); len(c.Mismatches) != 0 {
		t.Fatalf("mismatch %+v", c)
	}
}

// make verify-summary must notice when the read model drifts: a missing order, an extra count, a row with no
// orders behind it.
func TestIntegrationCompareFindsDrift(t *testing.T) {
	if err := pg.TruncateAll(context.Background()); err != nil {
		t.Fatal(err)
	}
	cat := seedCatalog(t)
	payOrder(t, cat.categories[0], 2, "PAID") // never reported
	exec(t, `INSERT INTO sales_summary (event_id, category_id, tickets_sold, revenue_idr, orders_count) VALUES ($1, $2, 1, 1, 1)`,
		cat.categories[2].eventID, cat.categories[2].id) // nothing behind it
	c := compare(t)
	if c.Rows != 2 || len(c.Mismatches) != 2 {
		t.Fatalf("comparison %+v, want 2 mismatching rows", c)
	}
	byCat := map[uuid.UUID]report.Mismatch{}
	for _, m := range c.Mismatches {
		byCat[m.CategoryID] = m
	}
	if m := byCat[cat.categories[0].id]; m.DirectTicketsSold != 2 || m.SummaryTicketsSold != 0 || m.DirectOrdersCount != 1 {
		t.Fatalf("missing order not reported: %+v", m)
	}
	if m := byCat[cat.categories[2].id]; m.DirectTicketsSold != 0 || m.SummaryOrdersCount != 1 {
		t.Fatalf("phantom row not reported: %+v", m)
	}
}

func TestIntegrationEventSummaryUnknownEvent(t *testing.T) {
	if _, err := report.NewStore(pg.Pool).EventSummary(context.Background(), uuid.New()); err != report.ErrEventNotFound {
		t.Fatalf("err = %v, want ErrEventNotFound", err)
	}
}
