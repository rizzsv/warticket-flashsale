//go:build integration

// Package resilience_test is the W4-07 suite: the real worker (app.RunWorker: outbox relay, order.paid consumers,
// retry and dead-letter handling) runs in-process against PostgreSQL, Redis, RabbitMQ and Mailpit containers, and
// is stopped, restarted and fed duplicates and poison. Every scenario ends with the same check: each PAID order has
// exactly its tickets, one sent email, a confirmation and its share of the sales summary, and nothing is left in
// the outbox. Run it alone with `make test-resilience`.
package resilience_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rizzsv/warticket-flashsale/internal/app"
	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/report"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var (
	stack   *testutil.Stack
	broker  *testutil.RabbitMQEnv
	mailpit *testutil.MailpitEnv
	cfg     config.Config
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	var wg sync.WaitGroup
	errs := make([]error, 3)
	wg.Add(3)
	go func() { defer wg.Done(); stack, errs[0] = testutil.StartStack(ctx) }()
	go func() { defer wg.Done(); broker, errs[1] = testutil.StartRabbitMQ(ctx) }()
	go func() { defer wg.Done(); mailpit, errs[2] = testutil.StartMailpit(ctx) }()
	wg.Wait()
	cancel()
	code := 1
	if err := errors.Join(errs...); err != nil {
		fmt.Fprintf(os.Stderr, "start containers: %v\n", err)
	} else if cfg, err = workerConfig(); err != nil {
		fmt.Fprintf(os.Stderr, "worker config: %v\n", err)
	} else {
		code = m.Run()
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), time.Minute)
	for _, c := range []func(context.Context) error{mailpit.Close, broker.Close, stack.Close} {
		if err := c(closeCtx); err != nil {
			fmt.Fprintf(os.Stderr, "close: %v\n", err)
		}
	}
	closeCancel()
	os.Exit(code)
}

// workerConfig is the worker's configuration as cmd/worker would load it, with short intervals and retry delays
// so the scenarios take seconds.
func workerConfig() (config.Config, error) {
	return config.Parse(map[string]string{
		"APP_ENV":              "dev",
		"HTTP_PORT":            "8080",
		"DATABASE_URL":         stack.Postgres.DSN,
		"REDIS_URL":            stack.Redis.URL,
		"AMQP_URL":             broker.URL,
		"JWT_SECRET":           "resilience-suite-secret-not-used-0123456789",
		"SMTP_HOST":            mailpit.SMTPHost,
		"SMTP_PORT":            strconv.Itoa(mailpit.SMTPPort),
		"SMTP_TLS_POLICY":      "none",
		"SMTP_TIMEOUT":         "2s",
		"TICKET_EMAIL_LEASE":   "3s",
		"MQ_RETRY_DELAYS":      "500ms,1s,2s",
		"OUTBOX_POLL_INTERVAL": "50ms",
		"SWEEPER_INTERVAL":     "1s",
	})
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// worker is one in-process worker "process": its own broker client and app.RunWorker, stopped by cancelling them.
type worker struct {
	cancel context.CancelFunc
	wg     sync.WaitGroup
	err    error
}

func startWorker(t *testing.T) *worker {
	t.Helper()
	client, err := app.NewMQClient(cfg, quiet())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	w := &worker{cancel: cancel}
	w.wg.Add(2)
	go func() {
		defer w.wg.Done()
		client.Run(ctx)
	}()
	go func() {
		defer w.wg.Done()
		w.err = app.RunWorker(ctx, app.Deps{Config: cfg, Pool: stack.Postgres.Pool, Redis: stack.Redis.Client, MQ: client, Log: quiet()})
	}()
	t.Cleanup(func() { w.stop(t) })
	return w
}

// stop cancels the worker, as SIGTERM would, and waits for it; in-flight deliveries go back to their queues.
func (w *worker) stop(t *testing.T) {
	t.Helper()
	if w.cancel == nil {
		return
	}
	w.cancel()
	w.wg.Wait()
	w.cancel = nil
	if w.err != nil {
		t.Errorf("worker: %v", w.err)
	}
}

func reset(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := stack.Reset(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mailpit.DeleteAll(ctx); err != nil {
		t.Fatal(err)
	}
	// One channel per queue: purging a queue that does not exist yet (fresh broker) closes the channel.
	for _, q := range messaging.Topology(cfg.MQRetryDelays).Queues {
		withChannel(t, func(ch *amqp.Channel) {
			if _, err := ch.QueuePurge(q.Name, false); err != nil && !isNotFound(err) {
				t.Fatalf("purge %s: %v", q.Name, err)
			}
		})
	}
}

func isNotFound(err error) bool {
	var e *amqp.Error
	return errors.As(err, &e) && e.Code == amqp.NotFound
}

func withChannel(t *testing.T, f func(*amqp.Channel)) {
	t.Helper()
	conn, err := amqp.Dial(broker.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
			t.Error(err)
		}
	}()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	f(ch)
}

// brokerReady reports whether RabbitMQ accepts connections and serves the topology again after a restart.
func brokerReady() bool {
	conn, err := amqp.Dial(broker.URL)
	if err != nil {
		return false
	}
	ready := false
	if ch, err := conn.Channel(); err == nil {
		_, err = ch.QueueDeclarePassive(messaging.QueueOrderPaidTicket, true, false, false, false, nil)
		ready = err == nil
	}
	if err := conn.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		return false
	}
	return ready
}

func depth(t *testing.T, queue string) int {
	t.Helper()
	n := -1
	withChannel(t, func(ch *amqp.Channel) {
		q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		if err != nil {
			t.Fatalf("inspect %s: %v", queue, err)
		}
		n = q.Messages
	})
	return n
}

func count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	if err := stack.Postgres.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	return n
}

func exec(t *testing.T, q string, args ...any) {
	t.Helper()
	if _, err := stack.Postgres.Pool.Exec(context.Background(), q, args...); err != nil {
		t.Fatalf("%s: %v", q, err)
	}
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

type catalog struct{ eventID, catA, catB uuid.UUID }

func seedCatalog(t *testing.T) catalog {
	t.Helper()
	c := catalog{eventID: uuid.New(), catA: uuid.New(), catB: uuid.New()}
	now := time.Now().UTC()
	exec(t, `INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		VALUES ($1, 'Resilience Fest', 'GBK', $2, $3, $2, 'PUBLISHED')`, c.eventID, now.Add(48*time.Hour), now.Add(-time.Hour))
	exec(t, `INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold) VALUES
		($1, $3, 'VIP', 250000, 100000, 0), ($2, $3, 'Festival', 100000, 100000, 0)`, c.catA, c.catB, c.eventID)
	return c
}

// pay commits n PAID orders with their order.paid outbox rows, each in its own transaction, as the payment webhook
// does. Quantities cycle 1..3 and categories alternate.
func pay(t *testing.T, c catalog, n int32) {
	t.Helper()
	ctx := context.Background()
	for i := range n {
		cat, price := c.catA, int64(250000)
		if i%2 == 1 {
			cat, price = c.catB, 100000
		}
		qty := 1 + i%3
		userID, resvID, orderID := uuid.New(), uuid.New(), uuid.New()
		email := "buyer-" + userID.String()[:12] + "@example.com"
		now := time.Now().UTC()
		ev := order.PaidEvent{Version: order.EventVersion, OrderID: orderID, UserID: userID, UserEmail: email,
			Items: []order.EventItem{{EventID: c.eventID, EventName: "Resilience Fest", CategoryID: cat, CategoryName: "x",
				Qty: qty, UnitPriceIDR: price}},
			AmountIDR: int64(qty) * price, PaymentRef: "pay_" + orderID.String()[:8], PaidAt: now}
		err := postgres.WithTx(ctx, stack.Postgres.Pool, func(tx pgx.Tx) error {
			for _, s := range []struct {
				q    string
				args []any
			}{
				{`INSERT INTO users (id, email, password_hash) VALUES ($1, $2, 'x')`, []any{userID, email}},
				{`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at)
				  VALUES ($1, $2, $3, $4, $5, 'CONVERTED', $6)`, []any{resvID, userID, c.eventID, cat, qty, now.Add(10 * time.Minute)}},
				{`INSERT INTO orders (id, user_id, reservation_id, total_idr, status, payment_ref, pay_before, paid_at)
				  VALUES ($1, $2, $3, $4, 'PAID', $5, $6, $7)`, []any{orderID, userID, resvID, ev.AmountIDR, ev.PaymentRef, now.Add(time.Hour), now}},
				{`INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr) VALUES ($1, $2, $3, $4, $5)`,
					[]any{uuid.New(), orderID, cat, qty, price}},
			} {
				if _, err := tx.Exec(ctx, s.q, s.args...); err != nil {
					return err
				}
			}
			return outbox.Add(ctx, tx, outbox.Event{AggregateType: order.AggregateOrder, AggregateID: orderID, Type: order.EventOrderPaid, Payload: ev})
		})
		if err != nil {
			t.Fatal(err)
		}
	}
}

// state is everything the final assertion looks at.
type state struct {
	paidOrders, outboxPending                       int
	tickets, wantTickets, ordersWithWrongTickets    int
	unconfirmed, unsentEmails                       int
	processedTicket, processedConfirm, processedRep int
	summaryMismatches, emails, distinctEmails       int
	queued                                          int // ready messages in work and delay queues
}

func readState(t *testing.T) state {
	t.Helper()
	var s state
	s.paidOrders = count(t, `SELECT count(*) FROM orders WHERE status = 'PAID'`)
	s.outboxPending = count(t, `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`)
	s.tickets = count(t, `SELECT count(*) FROM tickets`)
	s.wantTickets = count(t, `SELECT coalesce(sum(oi.qty), 0) FROM orders o JOIN order_items oi ON oi.order_id = o.id WHERE o.status = 'PAID'`)
	s.ordersWithWrongTickets = count(t, `SELECT count(*) FROM orders o
		WHERE o.status = 'PAID' AND (SELECT count(*) FROM tickets tk WHERE tk.order_id = o.id)
		  <> (SELECT sum(qty) FROM order_items oi WHERE oi.order_id = o.id)`)
	s.unconfirmed = count(t, `SELECT count(*) FROM orders WHERE status = 'PAID' AND confirmed_at IS NULL`)
	s.unsentEmails = count(t, `SELECT count(*) FROM orders o LEFT JOIN ticket_emails te ON te.order_id = o.id
		WHERE o.status = 'PAID' AND te.email_sent_at IS NULL`)
	for _, c := range []struct {
		consumer string
		n        *int
	}{{messaging.QueueOrderPaidTicket, &s.processedTicket}, {messaging.QueueOrderPaidConfirm, &s.processedConfirm},
		{messaging.QueueOrderPaidReport, &s.processedRep}} {
		*c.n = count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1`, c.consumer)
	}
	cmp, err := report.NewStore(stack.Postgres.Pool).Compare(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	s.summaryMismatches = len(cmp.Mismatches)
	msgs, err := mailpit.Messages(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	ids := map[string]bool{}
	for _, m := range msgs {
		ids[m.MessageID] = true
	}
	s.emails, s.distinctEmails = len(msgs), len(ids)
	for _, q := range []string{messaging.QueueOrderPaidTicket, messaging.QueueOrderPaidConfirm, messaging.QueueOrderPaidReport} {
		s.queued += depth(t, q)
		for _, d := range cfg.MQRetryDelays {
			s.queued += depth(t, messaging.RetryQueue(q, d))
		}
	}
	return s
}

// settled reports whether every PAID order has been fully processed and nothing is in flight.
func (s state) settled() bool {
	return s.outboxPending == 0 && s.tickets == s.wantTickets && s.ordersWithWrongTickets == 0 && s.unconfirmed == 0 &&
		s.unsentEmails == 0 && s.processedTicket == s.paidOrders && s.processedConfirm == s.paidOrders &&
		s.processedRep == s.paidOrders && s.summaryMismatches == 0 && s.distinctEmails == s.paidOrders && s.queued == 0
}

// assertSettled waits until the final assertion of W4-07 holds: tickets = qty of PAID orders and none doubled,
// summary = direct count, outbox pending = 0, one email and one confirmation per order, queues drained.
func assertSettled(t *testing.T, orders int) state {
	t.Helper()
	var s state
	waitUntil(t, 90*time.Second, "every order processed", func() bool {
		s = readState(t)
		return s.settled()
	})
	if s.paidOrders != orders {
		t.Fatalf("%d PAID orders, want %d", s.paidOrders, orders)
	}
	// Emails are at-least-once (decision C6): a copy may repeat only if a worker died between sending and
	// recording it. Every copy carries the order's stable Message-ID, so distinct ids = orders.
	t.Logf("settled: %d orders, %d tickets, %d emails (%d distinct)", s.paidOrders, s.tickets, s.emails, s.distinctEmails)
	return s
}

func deadLetters(t *testing.T) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, q := range []string{messaging.QueueOrderPaidTicket, messaging.QueueOrderPaidConfirm, messaging.QueueOrderPaidReport} {
		out[q] = depth(t, messaging.DeadLetterQueue(q))
	}
	return out
}

func assertNoDeadLetters(t *testing.T) {
	t.Helper()
	for q, n := range deadLetters(t) {
		if n != 0 {
			t.Fatalf("%d messages in %s", n, messaging.DeadLetterQueue(q))
		}
	}
}

// Scenario 1: 200 paid orders; the worker is stopped after about 50 ticket messages and started again. Every order
// ends with its tickets, none doubled.
func TestResilienceWorkerStoppedMidwayAndRestarted(t *testing.T) {
	reset(t)
	c := seedCatalog(t)
	pay(t, c, 200)
	w := startWorker(t)
	waitUntil(t, 60*time.Second, "about 50 ticket messages processed", func() bool {
		return count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1`, messaging.QueueOrderPaidTicket) >= 50
	})
	w.stop(t)
	stoppedAt := count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1`, messaging.QueueOrderPaidTicket)
	t.Logf("worker stopped after %d of 200 ticket messages", stoppedAt)
	if stoppedAt >= 200 {
		t.Fatal("worker finished before it was stopped; the scenario proved nothing")
	}
	startWorker(t)
	assertSettled(t, 200)
	assertNoDeadLetters(t)
}

// Scenario 2: RabbitMQ restarts while the relay is publishing; orders keep being paid while it is down. Every
// event is eventually delivered.
func TestResilienceBrokerRestartDuringRelay(t *testing.T) {
	reset(t)
	c := seedCatalog(t)
	startWorker(t)
	pay(t, c, 100)
	waitUntil(t, 60*time.Second, "relay under way", func() bool {
		return count(t, `SELECT count(*) FROM outbox_events WHERE published_at IS NOT NULL`) >= 20
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := broker.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	pay(t, c, 50) // checkout and webhooks never need the broker (outbox)
	pending := count(t, `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`)
	t.Logf("broker down with %d events pending", pending)
	if pending < 50 {
		t.Fatalf("%d events pending while the broker is down, want at least the 50 new ones", pending)
	}
	if err := broker.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Minute, "broker ready after restart", brokerReady)
	assertSettled(t, 150)
	assertNoDeadLetters(t)
}

// Scenario 3: order.paid messages published again by hand (same id and body) change neither tickets nor the
// summary, and send no extra email.
func TestResilienceManualDuplicatesChangeNothing(t *testing.T) {
	reset(t)
	c := seedCatalog(t)
	startWorker(t)
	pay(t, c, 30)
	before := assertSettled(t, 30)

	client, err := mq.New(mq.Config{URL: broker.URL, Exchange: messaging.ExchangeOrders}, messaging.Topology(cfg.MQRetryDelays), quiet())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	waitUntil(t, 30*time.Second, "publisher connected", client.Connected)
	rows, err := stack.Postgres.Pool.Query(ctx, `SELECT id, event_type, payload, created_at FROM outbox_events WHERE event_type = $1`,
		order.EventOrderPaid)
	if err != nil {
		t.Fatal(err)
	}
	var envs []mq.Envelope
	for rows.Next() {
		var (
			id      uuid.UUID
			typ     string
			payload []byte
			created time.Time
		)
		if err := rows.Scan(&id, &typ, &payload, &created); err != nil {
			t.Fatal(err)
		}
		envs = append(envs, mq.Envelope{ID: id.String(), Type: typ, OccurredAt: created.UTC(), Payload: json.RawMessage(payload)})
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		for _, env := range envs {
			if err := client.Publish(ctx, order.EventOrderPaid, env); err != nil {
				t.Fatal(err)
			}
		}
	}
	waitUntil(t, 60*time.Second, "90 duplicate deliveries per consumer drained", func() bool { return readState(t).queued == 0 })
	after := assertSettled(t, 30)
	if after.tickets != before.tickets || after.emails != before.emails || after.processedTicket != 30 {
		t.Fatalf("duplicates changed the result: before %+v, after %+v", before, after)
	}
	assertNoDeadLetters(t)
}

// Scenario 4: a broken message goes to every consumer's dead-letter queue on its first attempt; the orders around
// it are processed.
func TestResiliencePoisonMessageGoesToTheDeadLetterQueue(t *testing.T) {
	reset(t)
	c := seedCatalog(t)
	startWorker(t)
	client, err := mq.New(mq.Config{URL: broker.URL, Exchange: messaging.ExchangeOrders}, messaging.Topology(cfg.MQRetryDelays), quiet())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()
	waitUntil(t, 30*time.Second, "publisher connected", client.Connected)
	pay(t, c, 10)
	poison := uuid.NewString()
	if err := client.PublishMessage(ctx, messaging.ExchangeOrders, order.EventOrderPaid,
		mq.Message{ID: poison, Type: order.EventOrderPaid, Body: []byte(`{"id":"` + poison + `","payload":`)}); err != nil {
		t.Fatal(err)
	}
	pay(t, c, 10)
	assertSettled(t, 20)
	waitUntil(t, 30*time.Second, "poison in every dead-letter queue", func() bool {
		for _, n := range deadLetters(t) {
			if n != 1 {
				return false
			}
		}
		return true
	})
	for _, q := range []string{messaging.QueueOrderPaidTicket, messaging.QueueOrderPaidConfirm, messaging.QueueOrderPaidReport} {
		ds, _, err := client.Peek(ctx, messaging.DeadLetterQueue(q), 1)
		if err != nil || len(ds) != 1 {
			t.Fatalf("peek %s: %v", q, err)
		}
		if ds[0].MessageID != poison || mq.HeaderString(ds[0].Headers, mq.HeaderDeadLetterReason) != mq.ReasonPermanent ||
			mq.RetryCount(ds[0].Headers) != 0 {
			t.Fatalf("%s dead letter %s headers %v", q, ds[0].MessageID, ds[0].Headers)
		}
	}
}
