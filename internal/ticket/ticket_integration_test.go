//go:build integration

package ticket_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"

	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/order"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
	"github.com/rizzsv/warticket-flashsale/internal/ticket"
)

var (
	pg      *testutil.PostgresEnv
	mailpit *testutil.MailpitEnv
	broker  *testutil.RabbitMQEnv
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	var err error
	if pg, err = testutil.StartPostgres(ctx); err == nil {
		if mailpit, err = testutil.StartMailpit(ctx); err == nil {
			broker, err = testutil.StartRabbitMQ(ctx)
		}
	}
	cancel()
	code := 1
	if err != nil {
		fmt.Fprintf(os.Stderr, "start containers: %v\n", err)
	} else {
		code = m.Run()
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	for name, c := range map[string]interface{ Close(context.Context) error }{"rabbitmq": broker, "mailpit": mailpit, "postgres": pg} {
		if c == nil {
			continue
		}
		if err := c.Close(closeCtx); err != nil {
			fmt.Fprintf(os.Stderr, "close %s: %v\n", name, err)
		}
	}
	closeCancel()
	os.Exit(code)
}

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func reset(t *testing.T) {
	t.Helper()
	ctx := context.Background()
	if err := pg.TruncateAll(ctx); err != nil {
		t.Fatal(err)
	}
	if err := mailpit.DeleteAll(ctx); err != nil {
		t.Fatal(err)
	}
}

func smtpMailer(t *testing.T) *ticket.SMTPMailer {
	t.Helper()
	m, err := ticket.NewSMTPMailer(ticket.SMTPConfig{Host: mailpit.SMTPHost, Port: mailpit.SMTPPort,
		From: "WarTicket <tiket@warticket.local>", TLSPolicy: "none", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// paidOrder seeds a PAID order of qty seats and returns its order.paid payload.
func paidOrder(t *testing.T, qty int32, status string) order.PaidEvent {
	t.Helper()
	ctx := context.Background()
	userID, eventID, catID, resvID, orderID := uuid.New(), uuid.New(), uuid.New(), uuid.New(), uuid.New()
	email := "buyer-" + userID.String()[:8] + "@example.com"
	now := time.Now().UTC()
	stmts := []struct {
		q    string
		args []any
	}{
		{`INSERT INTO users (id, email, password_hash, role) VALUES ($1, $2, 'x', 'user')`, []any{userID, email}},
		{`INSERT INTO events (id, name, venue, starts_at, sale_starts_at, sale_ends_at, status)
		  VALUES ($1, 'Konser <Akbar> & Teman', 'GBK', $2, $3, $2, 'PUBLISHED')`, []any{eventID, now.Add(48 * time.Hour), now.Add(-time.Hour)}},
		{`INSERT INTO ticket_categories (id, event_id, name, price_idr, quota, sold) VALUES ($1, $2, 'VIP', 150000, 100, $3)`,
			[]any{catID, eventID, qty}},
		{`INSERT INTO reservations (id, user_id, event_id, category_id, qty, status, expires_at) VALUES ($1, $2, $3, $4, $5, 'CONVERTED', $6)`,
			[]any{resvID, userID, eventID, catID, qty, now.Add(10 * time.Minute)}},
		{`INSERT INTO orders (id, user_id, reservation_id, total_idr, status, payment_ref, pay_before, paid_at)
		  VALUES ($1, $2, $3, $4, $5, $6, $7, $8)`,
			[]any{orderID, userID, resvID, int64(qty) * 150000, status, "pay_" + orderID.String()[:8], now.Add(15 * time.Minute), now}},
		{`INSERT INTO order_items (id, order_id, category_id, qty, unit_price_idr) VALUES ($1, $2, $3, $4, 150000)`,
			[]any{uuid.New(), orderID, catID, qty}},
	}
	for _, s := range stmts {
		if _, err := pg.Pool.Exec(ctx, s.q, s.args...); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	return order.PaidEvent{
		Version: order.EventVersion, OrderID: orderID, UserID: userID, UserEmail: email,
		Items: []order.EventItem{{EventID: eventID, EventName: "Konser <Akbar> & Teman", CategoryID: catID, CategoryName: "VIP",
			Qty: qty, UnitPriceIDR: 150000}},
		AmountIDR: int64(qty) * 150000, PaymentRef: "pay_" + orderID.String()[:8], PaidAt: now,
	}
}

// message is the order.paid delivery the relay would publish for p.
func message(t *testing.T, id string, p order.PaidEvent) (mq.Delivery, []byte) {
	t.Helper()
	raw, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(mq.Envelope{ID: id, Type: order.EventOrderPaid, OccurredAt: time.Now().UTC(), Payload: raw})
	if err != nil {
		t.Fatal(err)
	}
	return mq.Delivery{MessageID: id, Type: order.EventOrderPaid, RoutingKey: order.EventOrderPaid, Body: body}, body
}

func count(t *testing.T, q string, args ...any) int {
	t.Helper()
	var n int
	if err := pg.Pool.QueryRow(context.Background(), q, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func emailsTo(t *testing.T, addr string) []testutil.MailpitMessage {
	t.Helper()
	msgs, err := mailpit.Messages(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var out []testutil.MailpitMessage
	for _, m := range msgs {
		for _, to := range m.To {
			if to.Address == addr {
				out = append(out, m)
			}
		}
	}
	return out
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

// AC2 (W4-04): the same order.paid message three times → tickets created once, email sent once.
// AC1 content: the email carries every ticket code and a QR per ticket (inline and attached).
func TestIntegrationSameMessageThreeTimesIssuesTicketsAndEmailOnce(t *testing.T) {
	reset(t)
	p := paidOrder(t, 3, "PAID")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	d, _ := message(t, uuid.NewString(), p)
	for i := range 3 {
		if err := issuer.Handle(context.Background(), d); err != nil {
			t.Fatalf("delivery %d: %v", i+1, err)
		}
	}

	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID); n != 3 {
		t.Fatalf("%d tickets, want 3", n)
	}
	if n := count(t, `SELECT count(*) FROM processed_messages WHERE consumer = $1`, ticket.ConsumerTicket); n != 1 {
		t.Fatalf("%d processed_messages rows, want 1", n)
	}
	if n := count(t, `SELECT count(*) FROM ticket_emails WHERE order_id = $1 AND email_sent_at IS NOT NULL AND attempts = 1`, p.OrderID); n != 1 {
		t.Fatal("ticket email not marked sent after exactly one attempt")
	}
	mails := emailsTo(t, p.UserEmail)
	if len(mails) != 1 {
		t.Fatalf("%d emails, want 1", len(mails))
	}
	detail, err := mailpit.Message(context.Background(), mails[0].ID)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := pg.Pool.Query(context.Background(), `SELECT code FROM tickets WHERE order_id = $1 ORDER BY seq`, p.OrderID)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var code string
		if err := rows.Scan(&code); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(detail.HTML, code) || !strings.Contains(detail.Text, code) {
			t.Errorf("email lacks ticket code %s", code)
		}
	}
	if len(detail.Inline) != 3 || len(detail.Attachments) != 3 {
		t.Fatalf("%d inline QR and %d attached QR, want 3 and 3", len(detail.Inline), len(detail.Attachments))
	}
	for _, a := range detail.Attachments {
		if a.ContentType != "image/png" {
			t.Errorf("attachment %s is %s", a.FileName, a.ContentType)
		}
	}
	if !strings.Contains(detail.HTML, "Konser &lt;Akbar&gt; &amp; Teman") {
		t.Error("event name not HTML-escaped in the email")
	}
	if detail.MessageID != "tickets."+p.OrderID.String()+"@warticket.local" {
		t.Errorf("Message-ID %q", detail.MessageID)
	}
}

// The idempotent receiver itself: a duplicate message stops at processed_messages and does no ticket work
// at all (no codes drawn, no inserts tried). uq_tickets_order_seq is only the second line of defence.
func TestIntegrationDuplicateMessageStopsAtProcessedMessages(t *testing.T) {
	reset(t)
	p := paidOrder(t, 3, "PAID")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	var drawn int64
	ticket.SetCodeGenerator(issuer, func() (string, error) {
		addInt(&drawn)
		return ticket.NewCode()
	})
	d, _ := message(t, uuid.NewString(), p)
	for range 3 {
		if err := issuer.Handle(context.Background(), d); err != nil {
			t.Fatal(err)
		}
	}
	if n := loadInt(&drawn); n != 3 {
		t.Fatalf("%d codes drawn for 3 deliveries of a 3-ticket order, want 3 (duplicates must stop at processed_messages)", n)
	}
}

// Duplicates handled at the same time (two workers): still one set of tickets and one email.
func TestIntegrationConcurrentDuplicatesIssueOnce(t *testing.T) {
	reset(t)
	p := paidOrder(t, 2, "PAID")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	d, _ := message(t, uuid.NewString(), p)
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- issuer.Handle(context.Background(), d)
		}()
	}
	wg.Wait()
	close(errs)
	// Deliveries that find the email lease taken report ErrEmailInProgress (W4-07): the broker retries them, and
	// by then the email is sent, so they finish without sending again.
	busy := 0
	for err := range errs {
		switch {
		case errors.Is(err, ticket.ErrEmailInProgress):
			busy++
		case err != nil:
			t.Fatal(err)
		}
	}
	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID); n != 2 {
		t.Fatalf("%d tickets, want 2", n)
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 1 {
		t.Fatalf("%d emails, want 1", n)
	}
	for range busy { // the retries
		if err := issuer.Handle(context.Background(), d); err != nil {
			t.Fatalf("retry after the email was sent: %v", err)
		}
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 1 {
		t.Fatalf("%d emails after retries, want 1", n)
	}
	t.Logf("%d of 8 concurrent deliveries found the email in progress", busy)
}

// W4-07: a worker that claimed the email lease and then died (no release, no mark) must not cost the email. The
// redelivery fails with ErrEmailInProgress while the lease runs, so it is retried rather than acknowledged; once
// the lease has expired, a retry sends the email.
func TestIntegrationEmailLeaseOfACrashedWorkerIsRetriedNotLost(t *testing.T) {
	reset(t)
	p := paidOrder(t, 1, "PAID")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	d, _ := message(t, uuid.NewString(), p)
	ctx := context.Background()
	// The crashed worker: tickets issued and the lease claimed, then nothing.
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO processed_messages (consumer, message_id) VALUES ($1, $2)`,
		ticket.ConsumerTicket, d.MessageID); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO tickets (id, order_id, seq, event_id, category_id, code, qr_png)
		VALUES ($1, $2, 1, $3, $4, 'ABCDEFGHJKLMNPQR', '\x89')`, uuid.New(), p.OrderID, p.Items[0].EventID, p.Items[0].CategoryID); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Pool.Exec(ctx, `INSERT INTO ticket_emails (order_id, recipient, attempts, claimed_until)
		VALUES ($1, $2, 1, now() + interval '2 minutes')`, p.OrderID, p.UserEmail); err != nil {
		t.Fatal(err)
	}
	if err := issuer.Handle(ctx, d); !errors.Is(err, ticket.ErrEmailInProgress) || errors.Is(err, mq.ErrPermanent) {
		t.Fatalf("redelivery under a live lease: err = %v, want transient ErrEmailInProgress", err)
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 0 {
		t.Fatalf("%d emails while the lease is held", n)
	}
	// The lease runs out (the retry delays add up to more than TICKET_EMAIL_LEASE by default).
	if _, err := pg.Pool.Exec(ctx, `UPDATE ticket_emails SET claimed_until = now() - interval '1 second' WHERE order_id = $1`,
		p.OrderID); err != nil {
		t.Fatal(err)
	}
	if err := issuer.Handle(ctx, d); err != nil {
		t.Fatalf("retry after the lease expired: %v", err)
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 1 {
		t.Fatalf("%d emails, want 1", n)
	}
	if count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID) != 1 {
		t.Fatal("tickets issued again")
	}
}

// A second, different message for the same order (cannot happen with the outbox's one-row rule, but the
// consumer must not rely on it): uq_tickets_order_seq keeps the tickets single.
func TestIntegrationDifferentMessageSameOrderAddsNoTickets(t *testing.T) {
	reset(t)
	p := paidOrder(t, 2, "PAID")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	for range 2 {
		d, _ := message(t, uuid.NewString(), p)
		if err := issuer.Handle(context.Background(), d); err != nil {
			t.Fatal(err)
		}
	}
	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID); n != 2 {
		t.Fatalf("%d tickets, want 2", n)
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 1 {
		t.Fatalf("%d emails, want 1", n)
	}
}

// failingMailer fails the first n sends.
type failingMailer struct {
	next  ticket.Mailer
	fails int
	calls int
	mu    sync.Mutex
}

func (f *failingMailer) SendTickets(ctx context.Context, e ticket.Email) error {
	f.mu.Lock()
	f.calls++
	fail := f.calls <= f.fails
	f.mu.Unlock()
	if fail {
		return errors.New("smtp: 451 try again later")
	}
	return f.next.SendTickets(ctx, e)
}

// Pitfall (W4-04): a failed email must not duplicate tickets. The tickets commit, the email records the error
// and releases its lease, and the redelivered message only sends the email.
func TestIntegrationFailedEmailIsRetriedWithoutNewTickets(t *testing.T) {
	reset(t)
	p := paidOrder(t, 2, "PAID")
	mailer := &failingMailer{next: smtpMailer(t), fails: 1}
	issuer := ticket.NewIssuer(pg.Pool, mailer, ticket.IssuerConfig{}, quiet())
	d, _ := message(t, uuid.NewString(), p)

	if err := issuer.Handle(context.Background(), d); err == nil {
		t.Fatal("first delivery: want the email error (the message is rejected and redelivered later)")
	}
	var attempts int
	var lastError *string
	var sent bool
	if err := pg.Pool.QueryRow(context.Background(), `SELECT attempts, last_error, email_sent_at IS NOT NULL
		FROM ticket_emails WHERE order_id = $1`, p.OrderID).Scan(&attempts, &lastError, &sent); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || lastError == nil || !strings.Contains(*lastError, "451") || sent {
		t.Fatalf("after failure: attempts=%d last_error=%v sent=%v", attempts, lastError, sent)
	}
	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID); n != 2 {
		t.Fatalf("tickets after the failed email: %d, want 2 (committed before the send)", n)
	}

	if err := issuer.Handle(context.Background(), d); err != nil {
		t.Fatalf("redelivery: %v", err)
	}
	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID); n != 2 {
		t.Fatalf("tickets after redelivery: %d, want 2", n)
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 1 {
		t.Fatalf("%d emails, want 1", n)
	}
	if n := count(t, `SELECT count(*) FROM ticket_emails WHERE order_id = $1 AND email_sent_at IS NOT NULL AND last_error IS NULL
		AND attempts = 2`, p.OrderID); n != 1 {
		t.Fatal("email not marked sent on the second attempt")
	}
}

// An order.paid for an order that is not PAID is refused and leaves nothing behind (no processed row, so a
// fixed message could still be processed).
func TestIntegrationOrderNotPaidIsRejected(t *testing.T) {
	reset(t)
	p := paidOrder(t, 1, "FAILED")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	d, _ := message(t, uuid.NewString(), p)
	if err := issuer.Handle(context.Background(), d); !errors.Is(err, ticket.ErrOrderNotPaid) {
		t.Fatalf("err = %v, want ErrOrderNotPaid", err)
	}
	if count(t, `SELECT count(*) FROM tickets`) != 0 || count(t, `SELECT count(*) FROM processed_messages`) != 0 ||
		count(t, `SELECT count(*) FROM ticket_emails`) != 0 {
		t.Fatal("rejected message left rows behind")
	}
	p2 := paidOrder(t, 1, "PAID")
	p2.UserID = uuid.New() // payload user does not own the order
	d2, _ := message(t, uuid.NewString(), p2)
	if err := issuer.Handle(context.Background(), d2); !errors.Is(err, ticket.ErrInvalidMessage) {
		t.Fatalf("user mismatch: err = %v, want ErrInvalidMessage", err)
	}
}

// AC3 (W4-04): ticket codes are unique across all orders, by database constraint.
func TestIntegrationTicketCodeIsGloballyUnique(t *testing.T) {
	reset(t)
	p := paidOrder(t, 1, "PAID")
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	d, _ := message(t, uuid.NewString(), p)
	if err := issuer.Handle(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	other := paidOrder(t, 1, "PAID")
	_, err := pg.Pool.Exec(context.Background(), `INSERT INTO tickets (id, order_id, seq, event_id, category_id, code, qr_png)
		SELECT gen_random_uuid(), $1, 1, event_id, category_id, code, qr_png FROM tickets WHERE order_id = $2`,
		other.OrderID, p.OrderID)
	if err == nil || !strings.Contains(err.Error(), "uq_tickets_code") {
		t.Fatalf("reusing a code in another order: err = %v, want uq_tickets_code violation", err)
	}
	if _, err := pg.Pool.Exec(context.Background(), `UPDATE tickets SET code = 'abc' WHERE order_id = $1`, p.OrderID); err == nil ||
		!strings.Contains(err.Error(), "chk_tickets_code_format") {
		t.Fatalf("malformed code: err = %v, want chk_tickets_code_format violation", err)
	}
}

// Step 5 (W4-04, decision C1): the confirm consumer records confirmed_at once, however often the message comes.
func TestIntegrationConfirmerRecordsConfirmationOnce(t *testing.T) {
	reset(t)
	p := paidOrder(t, 1, "PAID")
	c := ticket.NewConfirmer(pg.Pool, quiet())
	d, _ := message(t, uuid.NewString(), p)
	if err := c.Handle(context.Background(), d); err != nil {
		t.Fatal(err)
	}
	var first time.Time
	if err := pg.Pool.QueryRow(context.Background(), `SELECT confirmed_at FROM orders WHERE id = $1 AND status = 'PAID'`,
		p.OrderID).Scan(&first); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := c.Handle(context.Background(), d); err != nil {
			t.Fatal(err)
		}
	}
	d2, _ := message(t, uuid.NewString(), p) // another message, same order
	if err := c.Handle(context.Background(), d2); err != nil {
		t.Fatal(err)
	}
	var again time.Time
	if err := pg.Pool.QueryRow(context.Background(), `SELECT confirmed_at FROM orders WHERE id = $1`, p.OrderID).Scan(&again); err != nil {
		t.Fatal(err)
	}
	if !again.Equal(first) {
		t.Fatalf("confirmed_at moved from %s to %s", first, again)
	}
	failed := paidOrder(t, 1, "FAILED")
	d3, _ := message(t, uuid.NewString(), failed)
	if err := c.Handle(context.Background(), d3); !errors.Is(err, ticket.ErrOrderNotPaid) {
		t.Fatalf("FAILED order: err = %v", err)
	}
	if n := count(t, `SELECT count(*) FROM orders WHERE id = $1 AND confirmed_at IS NOT NULL`, failed.OrderID); n != 0 {
		t.Fatal("non-PAID order confirmed")
	}
}

// Through RabbitMQ: the same message published three times to the real topology reaches both consumers three
// times each; the result is one set of tickets, one email, one confirmation, and empty queues and DLQs.
func TestIntegrationDuplicateDeliveriesThroughRabbitMQ(t *testing.T) {
	reset(t)
	p := paidOrder(t, 2, "PAID")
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
	issuer := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet())
	confirmer := ticket.NewConfirmer(pg.Pool, quiet())
	var ticketAcks, confirmAcks int64
	countCalls := func(acks *int64, h mq.Handler) mq.Handler {
		return func(ctx context.Context, d mq.Delivery) error {
			err := h(ctx, d)
			if err == nil {
				addInt(acks)
			}
			return err
		}
	}
	for _, run := range []func(){
		func() { client.Run(ctx) },
		func() { client.Consume(ctx, messaging.QueueOrderPaidTicket, countCalls(&ticketAcks, issuer.Handle)) },
		func() {
			client.Consume(ctx, messaging.QueueOrderPaidConfirm, countCalls(&confirmAcks, confirmer.Handle))
		},
	} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			run()
		}()
	}
	waitUntil(t, 30*time.Second, "broker connection", client.Connected)

	id := uuid.NewString()
	_, body := message(t, id, p)
	var env mq.Envelope
	if err := json.Unmarshal(body, &env); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if err := client.Publish(ctx, order.EventOrderPaid, env); err != nil {
			t.Fatal(err)
		}
	}
	waitUntil(t, 30*time.Second, "three acknowledged deliveries per consumer", func() bool {
		return loadInt(&ticketAcks) == 3 && loadInt(&confirmAcks) == 3
	})

	if n := count(t, `SELECT count(*) FROM tickets WHERE order_id = $1`, p.OrderID); n != 2 {
		t.Fatalf("%d tickets, want 2", n)
	}
	if n := len(emailsTo(t, p.UserEmail)); n != 1 {
		t.Fatalf("%d emails, want 1", n)
	}
	if n := count(t, `SELECT count(*) FROM orders WHERE id = $1 AND confirmed_at IS NOT NULL`, p.OrderID); n != 1 {
		t.Fatal("order not confirmed")
	}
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
	for _, q := range []string{messaging.QueueOrderPaidTicket, messaging.QueueOrderPaidConfirm,
		messaging.DeadLetterQueue(messaging.QueueOrderPaidTicket), messaging.DeadLetterQueue(messaging.QueueOrderPaidConfirm)} {
		info, err := ch.QueueDeclarePassive(q, true, false, false, false, nil)
		if err != nil {
			t.Fatal(err)
		}
		if info.Messages != 0 {
			t.Fatalf("queue %s holds %d messages, want 0", q, info.Messages)
		}
	}
	// The report queue also got the three copies; its consumer arrives in W4-05. Leave the queue empty.
	if _, err := ch.QueuePurge(messaging.QueueOrderPaidReport, false); err != nil {
		t.Fatal(err)
	}
}

// Step 6 (W4-04): GET /v1/orders/{id}/tickets reads the buyer's tickets; another user's order is not found.
func TestIntegrationReaderShowsOnlyTheBuyersTickets(t *testing.T) {
	reset(t)
	p := paidOrder(t, 2, "PAID")
	reader := ticket.NewReader(pg.Pool)
	ctx := context.Background()

	before, err := reader.OrderTickets(ctx, p.UserID, p.OrderID)
	if err != nil || len(before.Tickets) != 0 || before.EmailSentAt != nil || before.ConfirmedAt != nil {
		t.Fatalf("before the consumers: %+v %v", before, err)
	}
	d, _ := message(t, uuid.NewString(), p)
	if err := ticket.NewIssuer(pg.Pool, smtpMailer(t), ticket.IssuerConfig{}, quiet()).Handle(ctx, d); err != nil {
		t.Fatal(err)
	}
	if err := ticket.NewConfirmer(pg.Pool, quiet()).Handle(ctx, d); err != nil {
		t.Fatal(err)
	}
	got, err := reader.OrderTickets(ctx, p.UserID, p.OrderID)
	if err != nil {
		t.Fatal(err)
	}
	if got.OrderStatus != "PAID" || got.ConfirmedAt == nil || got.EmailSentAt == nil || len(got.Tickets) != 2 ||
		got.Tickets[0].Seq != 1 || got.Tickets[1].Seq != 2 || got.Tickets[0].EventName != "Konser <Akbar> & Teman" ||
		got.Tickets[0].CategoryName != "VIP" || len(got.Tickets[0].QRPNG) == 0 || got.Tickets[0].Code == got.Tickets[1].Code {
		t.Fatalf("tickets %+v", got)
	}
	if _, err := reader.OrderTickets(ctx, uuid.New(), p.OrderID); !errors.Is(err, ticket.ErrOrderNotFound) {
		t.Fatalf("another user: err = %v, want ErrOrderNotFound", err)
	}
	if _, err := reader.OrderTickets(ctx, p.UserID, uuid.New()); !errors.Is(err, ticket.ErrOrderNotFound) {
		t.Fatalf("unknown order: err = %v, want ErrOrderNotFound", err)
	}
}
