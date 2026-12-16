//go:build integration

package ticket_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rizzsv/warticket-flashsale/internal/dlq"
	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/ticket"
)

// Short delays for tests (MQ_RETRY_DELAYS); production defaults are 5s,30s,2m.
var testDelays = []time.Duration{400 * time.Millisecond, 800 * time.Millisecond, 1600 * time.Millisecond}

// pipeline runs the worker's order.paid side against the test containers: broker client with the retry policy,
// outbox relay, ticket and confirm consumers, and the admin DLQ endpoints over HTTP.
type pipeline struct {
	client *mq.Client
	admin  *httptest.Server
	mu     sync.Mutex
	at     map[string][]time.Time // ticket consumer attempts per message id
}

func startPipeline(t *testing.T) *pipeline {
	t.Helper()
	policy := messaging.RetryPolicy(testDelays)
	policy.Jitter = func(time.Duration) time.Duration { return 0 } // exact gaps to assert on
	client, err := mq.New(mq.Config{URL: broker.URL, Exchange: messaging.ExchangeOrders, MinBackoff: 50 * time.Millisecond,
		MaxBackoff: time.Second, Retry: policy}, messaging.Topology(testDelays), quiet())
	if err != nil {
		t.Fatal(err)
	}
	p := &pipeline{client: client, at: map[string][]time.Time{}}
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	confirmer := ticket.NewConfirmer(pg.Pool, quiet())
	relay := outbox.NewRelay(pg.Pool, client, outbox.RelayConfig{PollInterval: 50 * time.Millisecond}, quiet())
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for _, run := range []func(){
		func() { client.Run(ctx) },
		func() { relay.Run(ctx) },
		func() {
			client.Consume(ctx, messaging.QueueOrderPaidTicket, func(ctx context.Context, d mq.Delivery) error {
				p.mu.Lock()
				p.at[d.MessageID] = append(p.at[d.MessageID], time.Now())
				p.mu.Unlock()
				return issuer.Handle(ctx, d)
			})
		},
		func() { client.Consume(ctx, messaging.QueueOrderPaidConfirm, confirmer.Handle) },
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run()
		}()
	}
	r := chi.NewRouter()
	dlq.NewHandler(client, quiet()).RegisterRoutes(r) // admin authz is covered by the handler and e2e tests
	p.admin = httptest.NewServer(r)
	t.Cleanup(func() {
		p.admin.Close()
		cancel()
		wg.Wait()
		purgeQueues(t)
	})
	waitUntil(t, 30*time.Second, "broker connection", client.Connected)
	return p
}

func (p *pipeline) attempts(id string) []time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]time.Time(nil), p.at[id]...)
}

// payWithEvent seeds a PAID order and its order.paid outbox row, as the payment webhook does.
func payWithEvent(t *testing.T, qty int32) (order.PaidEvent, string) {
	t.Helper()
	p := paidOrder(t, qty, "PAID")
	ctx := context.Background()
	if err := postgres.WithTx(ctx, pg.Pool, func(tx pgx.Tx) error {
		return outbox.Add(ctx, tx, outbox.Event{AggregateType: order.AggregateOrder, AggregateID: p.OrderID, Type: order.EventOrderPaid, Payload: p})
	}); err != nil {
		t.Fatal(err)
	}
	var id string
	if err := pg.Pool.QueryRow(ctx, `SELECT id::text FROM outbox_events WHERE aggregate_id = $1`, p.OrderID).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return p, id
}

type peekBody struct {
	Depth    int           `json:"depth"`
	Messages []dlq.Message `json:"messages"`
}

func (p *pipeline) peek(t *testing.T, queue string) peekBody {
	t.Helper()
	var b peekBody
	p.call(t, http.MethodGet, "/v1/admin/dlq/"+queue, &b)
	return b
}

func (p *pipeline) replay(t *testing.T, queue string) int {
	t.Helper()
	var b struct {
		Replayed int `json:"replayed"`
	}
	p.call(t, http.MethodPost, "/v1/admin/dlq/"+queue+"/replay", &b)
	return b.Replayed
}

func (p *pipeline) call(t *testing.T, method, path string, out any) {
	t.Helper()
	req, err := http.NewRequestWithContext(context.Background(), method, p.admin.URL+path, nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := resp.Body.Close(); err != nil {
			t.Error(err)
		}
	}()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("%s %s: %d", method, path, resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		t.Fatal(err)
	}
}

// purgeQueues empties every work, delay and dead-letter queue, so the next test starts clean.
func purgeQueues(t *testing.T) {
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
	for _, q := range messaging.Topology(testDelays).Queues {
		if _, err := ch.QueuePurge(q.Name, false); err != nil {
			t.Fatalf("purge %s: %v", q.Name, err)
		}
	}
}

// AC1 + AC2 (W4-06): with Mailpit down the e-ticket message is retried three times with growing gaps and then
// dead-lettered; with Mailpit back, a replay sends the email once and issues no new tickets. Replaying the same
// message again changes nothing.
func TestIntegrationMailpitDownRetriesThenReplaySendsOnce(t *testing.T) {
	reset(t)
	ctx := context.Background()
	if err := mailpit.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	restarted := false
	t.Cleanup(func() {
		if !restarted {
			if err := mailpit.Start(context.Background()); err != nil {
				t.Error(err)
			}
		}
	})
	p := startPipeline(t)
	paid, msgID := payWithEvent(t, 2)
	ticketDLQ := messaging.QueueOrderPaidTicket

	waitUntil(t, 30*time.Second, "e-ticket message dead-lettered", func() bool { return p.peek(t, ticketDLQ).Depth == 1 })
	at := p.attempts(msgID)
	if len(at) != 4 {
		t.Fatalf("%d attempts, want 4 (1 + 3 retries)", len(at))
	}
	var prev time.Duration
	for i, d := range testDelays {
		gap := at[i+1].Sub(at[i])
		if gap < d-20*time.Millisecond || gap > d+2*time.Second || gap <= prev {
			t.Fatalf("gap before attempt %d = %s, want about %s and longer than %s", i+2, gap, d, prev)
		}
		prev = gap
		t.Logf("attempt %d after %s", i+2, gap.Round(time.Millisecond))
	}
	dead := p.peek(t, ticketDLQ).Messages[0]
	if dead.MessageID != msgID || dead.RetryCount != 3 || dead.Reason != mq.ReasonRetriesExhausted ||
		!strings.Contains(dead.LastError, "smtp") || dead.Body == nil {
		t.Fatalf("dead letter %+v", dead)
	}
	// Tickets were issued on the first attempt and never again; only the email is missing.
	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, paid.OrderID); n != 2 {
		t.Fatalf("%d tickets, want 2", n)
	}
	if n := count(t, `SELECT attempts FROM ticket_emails WHERE order_id = $1 AND email_sent_at IS NULL AND last_error IS NOT NULL`,
		paid.OrderID); n != 4 {
		t.Fatalf("ticket_emails attempts %d, want 4", n)
	}
	// The confirm consumer never depended on SMTP.
	if n := count(t, `SELECT count(*) FROM orders WHERE id = $1 AND confirmed_at IS NOT NULL`, paid.OrderID); n != 1 {
		t.Fatal("order not confirmed")
	}

	if err := mailpit.Start(ctx); err != nil {
		t.Fatal(err)
	}
	restarted = true
	if n := p.replay(t, ticketDLQ); n != 1 {
		t.Fatalf("replayed %d, want 1", n)
	}
	waitUntil(t, 30*time.Second, "email after replay", func() bool { return len(emailsTo(t, paid.UserEmail)) == 1 })
	waitUntil(t, 10*time.Second, "email recorded as sent", func() bool {
		return count(t, `SELECT count(*) FROM ticket_emails WHERE order_id = $1 AND email_sent_at IS NOT NULL`, paid.OrderID) == 1
	})

	// The same message replayed once more (e.g. an operator replays twice): no new ticket, no second email.
	if err := p.client.PublishMessage(ctx, "", messaging.DeadLetterQueue(ticketDLQ), mq.Message{ID: msgID, Type: order.EventOrderPaid,
		Body: mustBody(t, msgID, paid)}); err != nil {
		t.Fatal(err)
	}
	if n := p.replay(t, ticketDLQ); n != 1 {
		t.Fatalf("second replay moved %d, want 1", n)
	}
	waitUntil(t, 10*time.Second, "second replay handled", func() bool { return len(p.attempts(msgID)) == 6 })
	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, paid.OrderID); n != 2 {
		t.Fatalf("%d tickets after replays, want 2", n)
	}
	if n := len(emailsTo(t, paid.UserEmail)); n != 1 {
		t.Fatalf("%d emails after replays, want 1", n)
	}
	if b := p.peek(t, ticketDLQ); b.Depth != 0 {
		t.Fatalf("DLQ holds %d", b.Depth)
	}
	if n := count(t, `SELECT count(*) FROM outbox_events WHERE published_at IS NULL`); n != 0 {
		t.Fatalf("%d outbox rows pending", n)
	}
}

// AC3 + AC4: a broken order.paid goes to the DLQ of every consumer on the first attempt, and the orders around it
// are processed normally.
func TestIntegrationPoisonMessageIsDeadLetteredAndOthersFlow(t *testing.T) {
	reset(t)
	p := startPipeline(t)
	ctx := context.Background()
	poisonID := uuid.NewString()
	if err := p.client.PublishMessage(ctx, messaging.ExchangeOrders, order.EventOrderPaid,
		mq.Message{ID: poisonID, Type: order.EventOrderPaid, Body: []byte(`{"id": "` + poisonID + `", "payload": {not json`)}); err != nil {
		t.Fatal(err)
	}
	var orders []order.PaidEvent
	for range 20 {
		paid, _ := payWithEvent(t, 1)
		orders = append(orders, paid)
	}
	waitUntil(t, 30*time.Second, "20 emails", func() bool {
		msgs, err := mailpit.Messages(ctx)
		return err == nil && len(msgs) == 20
	})
	for _, q := range []string{messaging.QueueOrderPaidTicket, messaging.QueueOrderPaidConfirm} {
		waitUntil(t, 10*time.Second, "poison in "+q+" DLQ", func() bool { return p.peek(t, q).Depth == 1 })
		dead := p.peek(t, q).Messages[0]
		if dead.MessageID != poisonID || dead.Reason != mq.ReasonPermanent || dead.RetryCount != 0 || dead.Body != nil ||
			!strings.Contains(dead.BodyText, "not json") {
			t.Fatalf("%s dead letter %+v", q, dead)
		}
	}
	if n := len(p.attempts(poisonID)); n != 1 {
		t.Fatalf("poison handled %d times by the ticket consumer, want 1", n)
	}
	for _, o := range orders {
		if count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, o.OrderID) != 1 ||
			count(t, `SELECT count(*) FROM orders WHERE id = $1 AND confirmed_at IS NOT NULL`, o.OrderID) != 1 {
			t.Fatalf("order %s not processed", o.OrderID)
		}
	}
}

func mustBody(t *testing.T, id string, p order.PaidEvent) []byte {
	t.Helper()
	_, body := message(t, id, p)
	return body
}
