package ticket

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	ticketdb "github.com/rizzsv/warticket-flashsale/internal/ticket/db"
)

// processed_messages.consumer names: the queue each consumer reads.
const (
	ConsumerTicket  = messaging.QueueOrderPaidTicket
	ConsumerConfirm = messaging.QueueOrderPaidConfirm
)

const (
	statusPaid = "PAID"

	// DefaultEmailLease is how long one consumer holds the right to send an order's email. It must outlast a
	// send (SMTP timeout); after it, another delivery may try again.
	DefaultEmailLease = 2 * time.Minute
	// DefaultSendTimeout bounds one SMTP send.
	DefaultSendTimeout = 15 * time.Second

	codeAttempts       = 3
	maxLastErrorLen    = 500
	bookkeepingTimeout = 10 * time.Second
)

// ErrOrderNotPaid means an order.paid message names an order that is missing or not PAID. Retrying will not
// help: with decision C5 this indicates a bug, so it wraps mq.ErrPermanent and the message goes to the
// dead-letter queue without retries (W4-06).
var ErrOrderNotPaid = fmt.Errorf("order is not paid: %w", mq.ErrPermanent)

// ErrEmailInProgress means another delivery holds the lease on the order's ticket email and it is not sent yet.
// It is transient: the message is retried (W4-06), and once the holder has sent the email, or its lease has
// expired because it crashed, a later attempt finishes. Acknowledging instead would lose the email whenever the
// holder dies between claiming and marking (W4-07).
var ErrEmailInProgress = errors.New("ticket email is being sent by another delivery")

// DB is what the consumers need from PostgreSQL; *pgxpool.Pool implements it.
type DB interface {
	postgres.Beginner
	ticketdb.DBTX
}

// IssuerConfig configures an Issuer. Zero values mean the defaults.
type IssuerConfig struct {
	EmailLease  time.Duration
	SendTimeout time.Duration
}

// Issuer is the order.paid.ticket consumer. It works in two steps so that a failed email never duplicates
// tickets: (1) one transaction records the message, creates the tickets and queues the email; (2) after the
// commit it claims the email, sends it and marks it sent. A redelivered message skips step 1 and only sends
// the email if it is still unsent, so the email is retried until it goes out once.
type Issuer struct {
	db     DB
	mailer Mailer
	cfg    IssuerConfig
	log    *slog.Logger

	newCode func() (string, error)
	newQR   func(code string) ([]byte, error)
}

// NewIssuer returns an Issuer.
func NewIssuer(db DB, mailer Mailer, cfg IssuerConfig, log *slog.Logger) *Issuer {
	if log == nil {
		log = slog.Default()
	}
	if cfg.EmailLease <= 0 {
		cfg.EmailLease = DefaultEmailLease
	}
	if cfg.SendTimeout <= 0 {
		cfg.SendTimeout = DefaultSendTimeout
	}
	return &Issuer{db: db, mailer: mailer, cfg: cfg, log: log, newCode: NewCode, newQR: NewQRPNG}
}

// Handle processes one order.paid delivery (an mq.Handler).
func (i *Issuer) Handle(ctx context.Context, d mq.Delivery) error {
	ev, err := decodePaid(d)
	if err != nil {
		return err
	}
	issued, err := i.issue(ctx, d.MessageID, ev)
	if err != nil {
		return err
	}
	if issued > 0 {
		i.log.Info("tickets issued", slog.String("order_id", ev.OrderID.String()), slog.Int("tickets", issued),
			slog.String("message_id", d.MessageID))
	}
	return i.sendEmail(ctx, ev.OrderID)
}

// issue runs step 1 and returns how many tickets it created (0 for a duplicate message).
func (i *Issuer) issue(ctx context.Context, messageID string, ev paidEvent) (int, error) {
	for attempt := 1; ; attempt++ {
		var issued int
		err := postgres.WithTx(ctx, i.db, func(tx pgx.Tx) error {
			var err error
			issued, err = i.issueInTx(ctx, ticketdb.New(tx), messageID, ev)
			return err
		})
		// A code collision (80 random bits: practically never) aborts the transaction; draw new codes.
		if attempt < codeAttempts && isConstraint(err, "uq_tickets_code") {
			i.log.Warn("ticket code collision; retrying", slog.String("order_id", ev.OrderID.String()))
			continue
		}
		return issued, err
	}
}

func (i *Issuer) issueInTx(ctx context.Context, q *ticketdb.Queries, messageID string, ev paidEvent) (int, error) {
	fresh, err := q.MarkMessageProcessed(ctx, ticketdb.MarkMessageProcessedParams{Consumer: ConsumerTicket, MessageID: messageID})
	if err != nil {
		return 0, fmt.Errorf("record message: %w", err)
	}
	if fresh == 0 {
		return 0, nil // duplicate: the tickets exist
	}
	if err := checkPaid(ctx, q, ev); err != nil {
		return 0, err
	}
	issued := 0
	seq := int32(0)
	for _, it := range ev.Items {
		for range it.Qty {
			seq++
			code, err := i.newCode()
			if err != nil {
				return 0, err
			}
			png, err := i.newQR(code)
			if err != nil {
				return 0, err
			}
			n, err := q.InsertTicket(ctx, ticketdb.InsertTicketParams{
				ID: uuid.New(), OrderID: ev.OrderID, Seq: seq, EventID: it.EventID, CategoryID: it.CategoryID,
				Code: code, QrPng: png,
			})
			if err != nil {
				return 0, fmt.Errorf("insert ticket: %w", err)
			}
			issued += int(n) // 0 when another message already ticketed this order (uq_tickets_order_seq)
		}
	}
	if err := q.InsertTicketEmail(ctx, ticketdb.InsertTicketEmailParams{OrderID: ev.OrderID, Recipient: ev.UserEmail}); err != nil {
		return 0, fmt.Errorf("queue ticket email: %w", err)
	}
	return issued, nil
}

func checkPaid(ctx context.Context, q *ticketdb.Queries, ev paidEvent) error {
	o, err := q.GetOrderForTickets(ctx, ev.OrderID)
	if errors.Is(err, pgx.ErrNoRows) {
		return fmt.Errorf("%w: order %s not found", ErrOrderNotPaid, ev.OrderID)
	}
	if err != nil {
		return fmt.Errorf("load order: %w", err)
	}
	if o.Status != statusPaid {
		return fmt.Errorf("%w: order %s is %s", ErrOrderNotPaid, ev.OrderID, o.Status)
	}
	if o.UserID != ev.UserID {
		return fmt.Errorf("%w: user_id does not match order %s", ErrInvalidMessage, ev.OrderID)
	}
	return nil
}

// sendEmail runs step 2. Nothing to do when the email was sent or another consumer holds the lease.
func (i *Issuer) sendEmail(ctx context.Context, orderID uuid.UUID) error {
	q := ticketdb.New(i.db)
	claim, err := q.ClaimTicketEmail(ctx, ticketdb.ClaimTicketEmailParams{
		OrderID: orderID, LeaseSeconds: i.cfg.EmailLease.Seconds(),
	})
	if errors.Is(err, pgx.ErrNoRows) {
		// Sent already, or leased by another delivery that may have died before releasing.
		state, err := q.GetTicketEmail(ctx, orderID)
		if err != nil {
			return fmt.Errorf("read ticket email state: %w", err)
		}
		if state.EmailSentAt.Valid {
			return nil
		}
		return ErrEmailInProgress
	}
	if err != nil {
		return fmt.Errorf("claim ticket email: %w", err)
	}
	rows, err := q.ListOrderTickets(ctx, orderID)
	if err != nil {
		return i.releaseEmail(ctx, orderID, fmt.Errorf("load tickets: %w", err))
	}
	email := Email{To: claim.Recipient, OrderID: orderID, Tickets: make([]EmailTicket, 0, len(rows))}
	for _, r := range rows {
		email.Tickets = append(email.Tickets, EmailTicket{
			Seq: r.Seq, Code: r.Code, EventName: r.EventName, CategoryName: r.CategoryName, QRPNG: r.QrPng,
		})
	}

	sendCtx, cancel := context.WithTimeout(ctx, i.cfg.SendTimeout)
	err = i.mailer.SendTickets(sendCtx, email)
	cancel()
	if err != nil {
		return i.releaseEmail(ctx, orderID, fmt.Errorf("send ticket email (attempt %d): %w", claim.Attempts, err))
	}

	// The email is out. Mark it even if ctx ended meanwhile; if marking fails, the lease expires and a later
	// delivery sends it again (at-least-once, documented).
	mctx, mcancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer mcancel()
	if err := q.MarkTicketEmailSent(mctx, orderID); err != nil {
		return fmt.Errorf("ticket email sent but not marked: %w", err)
	}
	i.log.Info("ticket email sent", slog.String("order_id", orderID.String()), slog.Int("tickets", len(email.Tickets)),
		slog.Int("attempt", int(claim.Attempts)))
	return nil
}

// releaseEmail gives the lease back, records cause and returns it.
func (i *Issuer) releaseEmail(ctx context.Context, orderID uuid.UUID, cause error) error {
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), bookkeepingTimeout)
	defer cancel()
	if err := ticketdb.New(i.db).ReleaseTicketEmail(rctx, ticketdb.ReleaseTicketEmailParams{
		OrderID: orderID, LastError: pgtype.Text{String: truncate(cause.Error()), Valid: true},
	}); err != nil {
		return errors.Join(cause, fmt.Errorf("release ticket email: %w", err))
	}
	return cause
}

func isConstraint(err error, name string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.ConstraintName == name
}

func truncate(s string) string {
	if len(s) <= maxLastErrorLen {
		return s
	}
	s = s[:maxLastErrorLen]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
