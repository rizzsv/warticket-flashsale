//go:build integration

package mq_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var broker *testutil.RabbitMQEnv

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	b, err := testutil.StartRabbitMQ(ctx)
	cancel()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start rabbitmq: %v\n", err)
		os.Exit(1)
	}
	broker = b
	code := m.Run()
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := broker.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close rabbitmq: %v\n", err)
	}
	closeCancel()
	os.Exit(code)
}

const (
	waitFor = 30 * time.Second
	// waitForRestart covers a broker reboot, which is slower while other suites run in parallel.
	waitForRestart = 3 * time.Minute
)

// names is a private topology per test, so tests never see each other's messages.
type names struct {
	exchange, dlx, queue, dlq, key string
}

func newNames() names {
	id := uuid.NewString()[:8]
	return names{
		exchange: "test." + id, dlx: "test." + id + ".dlx",
		queue: "test." + id + ".work", dlq: "test." + id + ".work.dlq", key: "thing.happened",
	}
}

func (n names) topology() mq.Topology {
	return mq.Topology{
		Exchanges: []mq.Exchange{{Name: n.exchange, Kind: "topic"}, {Name: n.dlx, Kind: "direct"}},
		Queues: []mq.Queue{
			{
				Name:     n.queue,
				Args:     map[string]any{"x-dead-letter-exchange": n.dlx, "x-dead-letter-routing-key": n.queue},
				Bindings: []mq.Binding{{Exchange: n.exchange, Key: n.key}},
			},
			{Name: n.dlq, Bindings: []mq.Binding{{Exchange: n.dlx, Key: n.queue}}},
		},
	}
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// startClient runs a client until the test ends and waits until it is connected.
func startClient(t *testing.T, n names) *mq.Client {
	t.Helper()
	c, err := mq.New(mq.Config{URL: broker.URL, Exchange: n.exchange, MinBackoff: 50 * time.Millisecond, MaxBackoff: 500 * time.Millisecond},
		n.topology(), discard())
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
	eventually(t, "client connected", c.Connected)
	return c
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	eventuallyWithin(t, waitFor, what, cond)
}

func eventuallyWithin(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond) // polling external state with a deadline
	}
}

// depth returns the number of ready messages in queue, read through a separate connection.
func depth(t *testing.T, queue string) int {
	t.Helper()
	conn, err := amqp.Dial(broker.URL)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := conn.Close(); err != nil {
			t.Error(err)
		}
	}()
	ch, err := conn.Channel()
	if err != nil {
		t.Fatal(err)
	}
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		t.Fatalf("inspect %s: %v", queue, err)
	}
	return q.Messages
}

func envelope(t *testing.T, payload any) mq.Envelope {
	t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return mq.Envelope{ID: uuid.NewString(), Type: "thing.happened", OccurredAt: time.Now().UTC().Truncate(time.Millisecond), Payload: b}
}

// consume runs Consume until the test ends.
func consume(t *testing.T, c *mq.Client, queue string, h mq.Handler) context.CancelFunc {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Consume(ctx, queue, h)
	}()
	stop := func() {
		cancel()
		<-done
	}
	t.Cleanup(stop)
	return stop
}

func TestIntegrationPublishConsumeRoundTrip(t *testing.T) {
	n := newNames()
	c := startClient(t, n)
	got := make(chan mq.Delivery, 1)
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		got <- d
		return nil
	})

	env := envelope(t, map[string]int{"n": 1})
	env.TraceID = "trace-1"
	if err := c.Publish(context.Background(), n.key, env); err != nil {
		t.Fatalf("publish: %v", err)
	}
	select {
	case d := <-got:
		var back mq.Envelope
		if err := json.Unmarshal(d.Body, &back); err != nil {
			t.Fatal(err)
		}
		if d.MessageID != env.ID || d.Type != env.Type || back.ID != env.ID || !back.OccurredAt.Equal(env.OccurredAt) ||
			string(back.Payload) != string(env.Payload) || back.TraceID != "trace-1" {
			t.Fatalf("got %+v / %+v, want %+v", d, back, env)
		}
	case <-time.After(waitFor):
		t.Fatal("message not consumed")
	}
	eventually(t, "message acknowledged", func() bool { return depth(t, n.queue) == 0 })
}

func TestIntegrationHandlerErrorDeadLetters(t *testing.T) {
	n := newNames()
	c := startClient(t, n)
	var calls atomic.Int32
	consume(t, c, n.queue, func(context.Context, mq.Delivery) error {
		calls.Add(1)
		return errors.New("cannot process")
	})
	if err := c.Publish(context.Background(), n.key, envelope(t, "x")); err != nil {
		t.Fatal(err)
	}
	eventually(t, "message in the DLQ", func() bool { return depth(t, n.dlq) == 1 })
	if got := calls.Load(); got != 1 {
		t.Fatalf("handler called %d times, want 1: a rejected message must not loop", got)
	}
	if got := depth(t, n.queue); got != 0 {
		t.Fatalf("work queue still holds %d messages", got)
	}
}

// Manual ack: a message being handled when the consumer stops goes back to the queue, not to the DLQ.
func TestIntegrationShutdownRequeuesInFlightMessage(t *testing.T) {
	n := newNames()
	c := startClient(t, n)
	started := make(chan struct{})
	stop := consume(t, c, n.queue, func(ctx context.Context, _ mq.Delivery) error {
		close(started)
		<-ctx.Done()
		return ctx.Err()
	})
	if err := c.Publish(context.Background(), n.key, envelope(t, "x")); err != nil {
		t.Fatal(err)
	}
	<-started
	stop()
	eventually(t, "message back in the queue", func() bool { return depth(t, n.queue) == 1 })
	if got := depth(t, n.dlq); got != 0 {
		t.Fatalf("DLQ holds %d messages after a shutdown", got)
	}
}

// Prefetch: one slow consumer holds at most 20 unacknowledged messages; the rest stay ready in the queue.
func TestIntegrationPrefetchBoundsUnacknowledged(t *testing.T) {
	n := newNames()
	c := startClient(t, n)
	for range 30 {
		if err := c.Publish(context.Background(), n.key, envelope(t, "x")); err != nil {
			t.Fatal(err)
		}
	}
	release := make(chan struct{})
	consume(t, c, n.queue, func(context.Context, mq.Delivery) error {
		<-release
		return nil
	})
	eventually(t, "20 messages delivered", func() bool { return depth(t, n.queue) == 30-mq.DefaultPrefetch })
	close(release)
	eventually(t, "queue drained", func() bool { return depth(t, n.queue) == 0 })
}

// Publisher confirms: a publish the broker refuses is reported as an error, and the client recovers.
func TestIntegrationPublishFailureIsReportedAndClientRecovers(t *testing.T) {
	n := newNames()
	c := startClient(t, n)
	ctx, cancel := context.WithTimeout(context.Background(), waitFor)
	defer cancel()
	err := c.PublishMessage(ctx, "no-such-exchange-"+uuid.NewString(), n.key, mq.Message{ID: uuid.NewString(), Type: "x", Body: []byte("{}")})
	if err == nil {
		t.Fatal("publish to a missing exchange succeeded")
	}
	if err := c.PublishMessage(ctx, n.exchange, n.key, mq.Message{Body: []byte("{}")}); !errors.Is(err, mq.ErrInvalidMessage) {
		t.Fatalf("message without id: %v", err)
	}
	eventually(t, "client reconnected", c.Connected)
	if err := c.Publish(ctx, n.key, envelope(t, "after")); err != nil {
		t.Fatalf("publish after recovery: %v", err)
	}
	eventually(t, "message routed", func() bool { return depth(t, n.queue) == 1 })
}

// AC3: a broker restart is survived by publishers and consumers without restarting the process.
func TestIntegrationReconnectAfterBrokerRestart(t *testing.T) {
	n := newNames()
	c := startClient(t, n)
	var mu sync.Mutex
	seen := map[string]bool{}
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		mu.Lock()
		seen[d.MessageID] = true
		mu.Unlock()
		return nil
	})
	has := func(id string) func() bool {
		return func() bool {
			mu.Lock()
			defer mu.Unlock()
			return seen[id]
		}
	}
	before := envelope(t, "before")
	if err := c.Publish(context.Background(), n.key, before); err != nil {
		t.Fatal(err)
	}
	eventually(t, "message before restart", has(before.ID))

	ctx, cancel := context.WithTimeout(context.Background(), 2*waitForRestart)
	defer cancel()
	if err := broker.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, "client notices the outage", func() bool { return !c.Connected() })
	if err := broker.Start(ctx); err != nil {
		t.Fatal(err)
	}
	eventuallyWithin(t, waitForRestart, "client reconnected", c.Connected)

	after := envelope(t, "after")
	if err := c.Publish(ctx, n.key, after); err != nil {
		t.Fatalf("publish after restart: %v", err)
	}
	eventually(t, "consumer resubscribed and got the message", has(after.ID))
}
