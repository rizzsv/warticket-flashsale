//go:build integration

package outbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

const relayWait = 30 * time.Second

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func waitUntil(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", timeout, what)
		}
		time.Sleep(20 * time.Millisecond) // polling external state with a deadline
	}
}

// resetOutbox empties the table: a relay claims every unpublished row, including other tests' rows.
func resetOutbox(t *testing.T) {
	t.Helper()
	if _, err := pg.Pool.Exec(context.Background(), `DELETE FROM outbox_events`); err != nil {
		t.Fatal(err)
	}
}

// addEvents commits n events in one transaction and returns their IDs.
func addEvents(t *testing.T, n int, eventType string) []uuid.UUID {
	t.Helper()
	ctx := context.Background()
	ids := make([]uuid.UUID, n)
	if err := postgres.WithTx(ctx, pg.Pool, func(tx pgx.Tx) error {
		for i := range ids {
			ids[i] = uuid.New()
			if err := outbox.Add(ctx, tx, outbox.Event{ID: ids[i], AggregateType: "test", AggregateID: uuid.New(),
				Type: eventType, Payload: map[string]int{"version": 1, "i": i}}); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return ids
}

func unpublished(t *testing.T) int {
	t.Helper()
	var n int
	if err := pg.Pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// topic is a private exchange with one queue bound to every routing key.
type topic struct{ exchange, queue string }

func newTopic() topic {
	id := uuid.NewString()[:8]
	return topic{exchange: "relay-test." + id, queue: "relay-test." + id + ".all"}
}

// client runs an mq client publishing to tp.exchange until the test ends.
func (tp topic) client(t *testing.T) *mq.Client {
	t.Helper()
	c, err := mq.New(mq.Config{URL: broker.URL, Exchange: tp.exchange, MinBackoff: 50 * time.Millisecond, MaxBackoff: time.Second},
		mq.Topology{
			Exchanges: []mq.Exchange{{Name: tp.exchange, Kind: "topic"}},
			Queues:    []mq.Queue{{Name: tp.queue, Bindings: []mq.Binding{{Exchange: tp.exchange, Key: "#"}}}},
		}, quiet())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	waitUntil(t, relayWait, "client connected", c.Connected)
	return c
}

func amqpChannel(t *testing.T) *amqp.Channel {
	t.Helper()
	conn, err := amqp.Dial(broker.URL)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := conn.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
			t.Error(err)
		}
	})
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	return ch
}

func depth(t *testing.T, queue string) int {
	t.Helper()
	q, err := amqpChannel(t).QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	return q.Messages
}

// drain takes every ready message off queue and counts deliveries per message ID.
func drain(t *testing.T, queue string) map[string]int {
	t.Helper()
	ch := amqpChannel(t)
	seen := map[string]int{}
	for {
		d, ok, err := ch.Get(queue, true)
		if err != nil {
			t.Fatal(err)
		}
		if !ok {
			return seen
		}
		var env mq.Envelope
		if err := json.Unmarshal(d.Body, &env); err != nil || env.ID != d.MessageId || env.Type != d.Type {
			t.Fatalf("message %s: envelope %+v err %v", d.MessageId, env, err)
		}
		seen[d.MessageId]++
	}
}

func startRelay(t *testing.T, pub outbox.Publisher, cfg outbox.RelayConfig) *outbox.Relay {
	t.Helper()
	r := outbox.NewRelay(pg.Pool, pub, cfg, quiet())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return r
}

// Testing (W4-03) + AC3: 500 events, two relays (two processes: own broker connection each) in parallel. Every
// event is published, published_at is set on every row, and the broker received each message exactly once.
func TestIntegrationTwoRelaysPublishEveryEventExactlyOnce(t *testing.T) {
	resetOutbox(t)
	tp := newTopic()
	c1, c2 := tp.client(t), tp.client(t)
	ids := addEvents(t, 500, "order.paid")

	cfg := outbox.RelayConfig{BatchSize: 20, PollInterval: 50 * time.Millisecond}
	ctx, cancel := context.WithCancel(context.Background())
	relays := []*outbox.Relay{outbox.NewRelay(pg.Pool, c1, cfg, quiet()), outbox.NewRelay(pg.Pool, c2, cfg, quiet())}
	var wg sync.WaitGroup
	for _, r := range relays {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r.Run(ctx)
		}()
	}
	waitUntil(t, relayWait, "all 500 rows published", func() bool { return unpublished(t) == 0 })
	cancel()
	wg.Wait()

	if got := relays[0].Published() + relays[1].Published(); got != 500 {
		t.Fatalf("relays marked %d rows published, want 500", got)
	}
	t.Logf("split between relays: %d / %d", relays[0].Published(), relays[1].Published())
	// Publisher confirms: every publish is in the queue once the relays stopped.
	if d := depth(t, tp.queue); d != 500 {
		t.Fatalf("queue holds %d messages, want 500 (a relay published a row twice or lost one)", d)
	}
	seen := drain(t, tp.queue)
	for _, id := range ids {
		if seen[id.String()] != 1 {
			t.Fatalf("event %s delivered %d times", id, seen[id.String()])
		}
	}
}

// SKIP LOCKED, deterministically: rows locked by one relay's open transaction are invisible to another relay,
// which publishes only the rest.
func TestIntegrationRelaySkipsRowsLockedByAnotherRelay(t *testing.T) {
	resetOutbox(t)
	tp := newTopic()
	c := tp.client(t)
	addEvents(t, 10, "order.paid")

	ctx := context.Background()
	tx, err := pg.Pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(ctx); err != nil && !errors.Is(err, pgx.ErrTxClosed) {
			t.Error(err)
		}
	}()
	locked, err := tx.Query(ctx, `SELECT id FROM outbox_events ORDER BY created_at, id LIMIT 4 FOR UPDATE`)
	if err != nil {
		t.Fatal(err)
	}
	locked.Close()

	res, err := outbox.NewRelay(pg.Pool, c, outbox.RelayConfig{}, quiet()).RelayOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Claimed != 6 || res.Published != 6 || depth(t, tp.queue) != 6 {
		t.Fatalf("result %+v, queue %d: want the 6 unlocked rows only", res, depth(t, tp.queue))
	}
}

// AC1 (W4-03): in normal conditions an event reaches RabbitMQ less than a second after its transaction commits.
func TestIntegrationRelayPublishesWithinOneSecondOfCommit(t *testing.T) {
	resetOutbox(t)
	tp := newTopic()
	c := tp.client(t)
	startRelay(t, c, outbox.RelayConfig{}) // default 500 ms poll

	got := make(chan string, 16)
	go func() {
		c.Consume(t.Context(), tp.queue, func(_ context.Context, d mq.Delivery) error {
			got <- d.MessageID
			return nil
		})
	}()
	var worst time.Duration
	for range 5 {
		committed := time.Now()
		id := addEvents(t, 1, "order.paid")[0]
		select {
		case m := <-got:
			if m != id.String() {
				t.Fatalf("got %s, want %s", m, id)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("event not delivered")
		}
		worst = max(worst, time.Since(committed))
	}
	t.Logf("worst commit-to-consume latency: %s", worst)
	if worst >= time.Second {
		t.Fatalf("commit-to-consume latency %s, want < 1s", worst)
	}
}

// AC2 (W4-03): with RabbitMQ down for 30 seconds, checkout-side commits keep succeeding and every pending event
// is published once the broker is back.
func TestIntegrationRelayDeliversBacklogAfterThirtySecondOutage(t *testing.T) {
	resetOutbox(t)
	tp := newTopic()
	c := tp.client(t)
	startRelay(t, c, outbox.RelayConfig{PollInterval: 100 * time.Millisecond})
	before := addEvents(t, 20, "order.paid")
	waitUntil(t, relayWait, "first batch published", func() bool { return unpublished(t) == 0 })

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	if err := broker.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	outageStart := time.Now()
	during := addEvents(t, 50, "order.paid") // commits do not need the broker
	// The outage itself is the scenario: keep the broker down for 30 s, checking that nothing is lost meanwhile.
	for time.Since(outageStart) < 30*time.Second {
		if n := unpublished(t); n != len(during) {
			t.Fatalf("during the outage %d rows are pending, want %d", n, len(during))
		}
		time.Sleep(time.Second)
	}
	if err := broker.Start(ctx); err != nil {
		t.Fatal(err)
	}
	waitUntil(t, 3*time.Minute, "backlog published after the outage", func() bool { return unpublished(t) == 0 })

	seen := drain(t, tp.queue) // durable queue, persistent messages: the pre-outage batch survived the restart
	for _, id := range append(before, during...) {
		if seen[id.String()] < 1 {
			t.Fatalf("event %s never reached the queue", id)
		}
	}
	t.Logf("%d messages after the outage for %d events (at-least-once)", len(seen), len(before)+len(during))
}

// fakePublisher fails or cancels on demand; the database side of the relay is real.
type fakePublisher struct {
	connected atomic.Bool
	calls     atomic.Int32
	failFrom  int32 // calls >= failFrom fail (0: never)
	onCall    func(n int32)
}

func (f *fakePublisher) Connected() bool { return f.connected.Load() }

func (f *fakePublisher) Publish(ctx context.Context, _ string, _ mq.Envelope) error {
	n := f.calls.Add(1)
	if f.onCall != nil {
		f.onCall(n)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if f.failFrom > 0 && n >= f.failFrom {
		return errors.New("broker said no")
	}
	return nil
}

type rowState struct {
	published bool
	attempts  int
	lastError *string
}

func states(t *testing.T, ids []uuid.UUID) []rowState {
	t.Helper()
	out := make([]rowState, len(ids))
	for i, id := range ids {
		if err := pg.Pool.QueryRow(context.Background(), `SELECT published_at IS NOT NULL, attempts, last_error
			FROM outbox_events WHERE id = $1`, id).Scan(&out[i].published, &out[i].attempts, &out[i].lastError); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// Step 4 (W4-03): a failed publish leaves the row pending with attempts and last_error, stops the batch, and the
// row is sent by a later poll.
func TestIntegrationRelayRecordsFailureAndRetries(t *testing.T) {
	resetOutbox(t)
	var ids []uuid.UUID
	for range 3 { // separate commits: deterministic created_at order
		ids = append(ids, addEvents(t, 1, "order.paid")...)
	}
	pub := &fakePublisher{failFrom: 2}
	pub.connected.Store(true)
	relay := outbox.NewRelay(pg.Pool, pub, outbox.RelayConfig{}, quiet())

	res, err := relay.RelayOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.Claimed != 3 || res.Published != 1 || res.Failed != 1 || pub.calls.Load() != 2 {
		t.Fatalf("result %+v after %d publishes", res, pub.calls.Load())
	}
	s := states(t, ids)
	if !s[0].published || s[1].published || s[1].attempts != 1 || s[1].lastError == nil || *s[1].lastError != "broker said no" ||
		s[2].published || s[2].attempts != 0 {
		t.Fatalf("row states %+v", s)
	}

	pub.failFrom = 0
	if res, err := relay.RelayOnce(context.Background()); err != nil || res.Published != 2 {
		t.Fatalf("retry: %+v %v", res, err)
	}
	if s := states(t, ids); !s[1].published || !s[2].published || s[1].attempts != 1 {
		t.Fatalf("after retry %+v", s)
	}
}

// While the broker is disconnected the relay claims nothing, so it holds no row locks.
func TestIntegrationRelayIdlesWhileDisconnected(t *testing.T) {
	resetOutbox(t)
	ids := addEvents(t, 2, "order.paid")
	pub := &fakePublisher{}
	res, err := outbox.NewRelay(pg.Pool, pub, outbox.RelayConfig{}, quiet()).RelayOnce(context.Background())
	if err != nil || res != (outbox.RelayResult{}) || pub.calls.Load() != 0 {
		t.Fatalf("disconnected relay: %+v %v calls=%d", res, err, pub.calls.Load())
	}
	if s := states(t, ids); s[0].published || s[0].attempts != 0 {
		t.Fatalf("row touched: %+v", s)
	}
}

// Shutdown mid-batch: rows already confirmed are marked published; the interrupted one is not counted as a
// failure and stays pending.
func TestIntegrationRelayShutdownMidBatchKeepsBookkeeping(t *testing.T) {
	resetOutbox(t)
	var ids []uuid.UUID
	for range 4 {
		ids = append(ids, addEvents(t, 1, "order.paid")...)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	pub := &fakePublisher{onCall: func(n int32) {
		if n == 3 {
			cancel()
		}
	}}
	pub.connected.Store(true)
	res, err := outbox.NewRelay(pg.Pool, pub, outbox.RelayConfig{}, quiet()).RelayOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Published != 2 || res.Failed != 0 {
		t.Fatalf("result %+v", res)
	}
	s := states(t, ids)
	if !s[0].published || !s[1].published || s[2].published || s[2].attempts != 0 || s[3].published {
		t.Fatalf("row states %+v", s)
	}
}

// Step 6 (W4-03): rows published more than the retention ago are deleted; recent and unpublished rows stay.
func TestIntegrationRelayCleanupDeletesOnlyOldPublishedRows(t *testing.T) {
	resetOutbox(t)
	ids := addEvents(t, 4, "order.paid")
	ctx := context.Background()
	for i, age := range []string{"8 days", "6 days", "", "10 days"} {
		if age == "" {
			continue
		}
		q := `UPDATE outbox_events SET published_at = now() - $2::interval WHERE id = $1`
		if i == 3 {
			// Old but never published: only created long ago.
			q = `UPDATE outbox_events SET created_at = now() - $2::interval WHERE id = $1`
		}
		if _, err := pg.Pool.Exec(ctx, q, ids[i], age); err != nil {
			t.Fatal(err)
		}
	}
	n, err := outbox.NewRelay(pg.Pool, &fakePublisher{}, outbox.RelayConfig{Retention: 7 * 24 * time.Hour}, quiet()).Cleanup(ctx)
	if err != nil || n != 1 {
		t.Fatalf("deleted %d %v, want 1", n, err)
	}
	var left int
	if err := pg.Pool.QueryRow(ctx, `SELECT count(*) FROM outbox_events WHERE id = ANY($1)`, ids).Scan(&left); err != nil || left != 3 {
		t.Fatalf("rows left %d %v, want 3", left, err)
	}
}

func TestIntegrationRelayBacklog(t *testing.T) {
	resetOutbox(t)
	relay := outbox.NewRelay(pg.Pool, &fakePublisher{}, outbox.RelayConfig{}, quiet())
	if b, err := relay.Backlog(context.Background()); err != nil || b.Pending != 0 || b.OldestAge != 0 {
		t.Fatalf("empty backlog %+v %v", b, err)
	}
	ids := addEvents(t, 3, "order.paid")
	if _, err := pg.Pool.Exec(context.Background(), `UPDATE outbox_events SET created_at = now() - interval '90 seconds' WHERE id = $1`, ids[0]); err != nil {
		t.Fatal(err)
	}
	b, err := relay.Backlog(context.Background())
	if err != nil || b.Pending != 3 || b.OldestAge < 89*time.Second || b.OldestAge > 2*time.Minute {
		t.Fatalf("backlog %+v %v", b, err)
	}
}
