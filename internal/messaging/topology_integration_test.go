//go:build integration

package messaging_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rizzsv/warticket-flashsale/internal/messaging"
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
		t.Fatalf("queue %s not declared: %v", queue, err)
	}
	return q.Messages
}

// purge empties the application queues so the test does not depend on earlier runs against the same broker.
func purge(t *testing.T) {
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
	for _, q := range messaging.ConsumerQueues() {
		for _, name := range []string{q, messaging.DeadLetterQueue(q)} {
			if _, err := ch.QueuePurge(name, false); err != nil {
				t.Fatalf("purge %s: %v", name, err)
			}
		}
	}
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond) // polling broker state with a deadline
	}
}

// The application topology is declared on connect: order.paid fans out to the three work queues, and a
// rejected message lands in the DLQ of its own queue only.
func TestIntegrationApplicationTopology(t *testing.T) {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	c, err := mq.New(mq.Config{URL: broker.URL, Exchange: messaging.ExchangeOrders}, messaging.Topology(messaging.DefaultRetryDelays), log)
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
	eventually(t, "connected", c.Connected)
	purge(t)
	for _, q := range messaging.ConsumerQueues() {
		if depth(t, q) != 0 || depth(t, messaging.DeadLetterQueue(q)) != 0 {
			t.Fatalf("queue %s not empty at start", q)
		}
	}

	env := mq.Envelope{ID: uuid.NewString(), Type: messaging.RoutingKeyOrderPaid, OccurredAt: time.Now().UTC(), Payload: []byte(`{}`)}
	if err := c.Publish(ctx, messaging.RoutingKeyOrderPaid, env); err != nil {
		t.Fatal(err)
	}
	paidQueues := []string{messaging.QueueOrderPaidConfirm, messaging.QueueOrderPaidTicket, messaging.QueueOrderPaidReport}
	for _, q := range paidQueues {
		eventually(t, "order.paid in "+q, func() bool { return depth(t, q) == 1 })
	}
	if depth(t, messaging.QueueDiagnosticsPing) != 0 {
		t.Fatal("order.paid reached the diagnostics queue")
	}

	consumeCtx, stopConsume := context.WithCancel(ctx)
	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		c.Consume(consumeCtx, messaging.QueueOrderPaidTicket, func(context.Context, mq.Delivery) error {
			return errors.New("reject")
		})
	}()
	eventually(t, "rejected message in its DLQ", func() bool { return depth(t, messaging.DeadLetterQueue(messaging.QueueOrderPaidTicket)) == 1 })
	stopConsume()
	<-consumed
	for _, q := range []string{messaging.QueueOrderPaidConfirm, messaging.QueueOrderPaidReport} {
		if depth(t, messaging.DeadLetterQueue(q)) != 0 || depth(t, q) != 1 {
			t.Fatalf("rejecting from the ticket queue affected %s", q)
		}
	}
}
