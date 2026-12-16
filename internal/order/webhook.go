package order

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	orderdb "github.com/rizzsv/warticket-flashsale/internal/order/db"
	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

// StatusPaidAfterExpiry marks an order whose payment arrived after it expired and its stock was returned:
// the customer paid but gets no ticket and must be refunded (W3-04 step 4).
const StatusPaidAfterExpiry Status = "PAID_AFTER_EXPIRY"

// Payment event statuses sent by the gateway.
const (
	PaymentEventPaid   = "PAID"
	PaymentEventFailed = "FAILED"
)

// WebhookOutcome records what processing an event did; it is stored in processed_webhooks.outcome.
type WebhookOutcome string

// Webhook outcomes.
const (
	// OutcomePaid: PENDING_PAYMENT → PAID and sold += qty.
	OutcomePaid WebhookOutcome = "PAID"
	// OutcomeFailed: PENDING_PAYMENT → FAILED and the held stock returned to Redis after commit.
	OutcomeFailed WebhookOutcome = "FAILED"
	// OutcomePaidAfterExpiry: EXPIRED → PAID_AFTER_EXPIRY; sold and stock untouched, refund needed.
	OutcomePaidAfterExpiry WebhookOutcome = "PAID_AFTER_EXPIRY"
	// OutcomeRefundRequired: a PAID event that cannot be fulfilled (the order already FAILED, or sold would
	// exceed quota). Nothing is sold; the payment must be refunded.
	OutcomeRefundRequired WebhookOutcome = "REFUND_REQUIRED"
	// OutcomeIgnored: an event that changes nothing, e.g. FAILED after PAID or a second PAID.
	OutcomeIgnored WebhookOutcome = "IGNORED"
	// OutcomeMismatch: the event does not match the order (amount, order or reference differ).
	OutcomeMismatch WebhookOutcome = "MISMATCH"
	// OutcomeUnknownOrder: no order has this reference or ID.
	OutcomeUnknownOrder WebhookOutcome = "UNKNOWN_ORDER"
)

// ErrInvalidEvent is returned for a signed payload that is not a valid payment event.
var ErrInvalidEvent = errors.New("invalid payment event")

const (
	// maxEventFieldLen bounds event_id and payment_ref.
	maxEventFieldLen = 128
	// webhookReleaseTimeout bounds returning stock to Redis after a FAILED payment commits.
	webhookReleaseTimeout = 5 * time.Second
)

// PaymentEvent is a verified webhook payload.
type PaymentEvent struct {
	EventID    string     `json:"event_id"`
	PaymentRef string     `json:"payment_ref"`
	OrderID    uuid.UUID  `json:"order_id"`
	Status     string     `json:"status"`
	AmountIDR  int64      `json:"amount"`
	PaidAt     *time.Time `json:"paid_at"`
}

// Validate checks the fields the state machine relies on.
func (e PaymentEvent) Validate() error {
	switch {
	case e.EventID == "" || len(e.EventID) > maxEventFieldLen:
		return fmt.Errorf("%w: event_id", ErrInvalidEvent)
	case e.PaymentRef == "" || len(e.PaymentRef) > maxEventFieldLen:
		return fmt.Errorf("%w: payment_ref", ErrInvalidEvent)
	case e.OrderID == uuid.Nil:
		return fmt.Errorf("%w: order_id", ErrInvalidEvent)
	case e.Status != PaymentEventPaid && e.Status != PaymentEventFailed:
		return fmt.Errorf("%w: status", ErrInvalidEvent)
	case e.AmountIDR <= 0:
		return fmt.Errorf("%w: amount", ErrInvalidEvent)
	}
	return nil
}

// WebhookResult is the result of processing one delivery.
type WebhookResult struct {
	// Duplicate is true when the event_id was already processed; nothing changed.
	Duplicate bool
	Outcome   WebhookOutcome
	OrderID   uuid.UUID
}

// PaymentOrder is an order locked for a payment decision, with its stock coordinates.
type PaymentOrder struct {
	ID            uuid.UUID
	ReservationID uuid.UUID
	TotalIDR      int64
	Status        Status
	PaymentRef    *string
	CategoryID    uuid.UUID
	Qty           int32
	Quota         int32
}

// PaymentRepository is the persistence port of payment webhooks.
type PaymentRepository interface {
	InsertProcessedWebhook(ctx context.Context, ev PaymentEvent) (bool, error)
	SetProcessedWebhookOutcome(ctx context.Context, eventID string, outcome WebhookOutcome) error
	LockOrderForPaymentByRef(ctx context.Context, paymentRef string) (PaymentOrder, error)
	LockOrderForPaymentByID(ctx context.Context, orderID uuid.UUID) (PaymentOrder, error)
	TransitionOrder(ctx context.Context, orderID uuid.UUID, from, to Status, paymentRef string, paidAt *time.Time) error
	AttachPaymentRef(ctx context.Context, orderID uuid.UUID, paymentRef string) error
	IncrementSoldWithinQuota(ctx context.Context, categoryID uuid.UUID, qty int32) (bool, error)
	// LoadOrderSnapshot reads the order as event payloads describe it (W4-02).
	LoadOrderSnapshot(ctx context.Context, orderID uuid.UUID) (Snapshot, error)
	WithTx(tx pgx.Tx) PaymentRepository
}

// PaymentWebhookService applies verified payment events to orders exactly once.
type PaymentWebhookService struct {
	repo   PaymentRepository
	txPool postgres.Beginner
	stock  StockReleaser
	log    *slog.Logger
	now    func() time.Time
	// writeEvent writes order.paid / order.failed in the webhook transaction (W4-02); outbox.Add in production.
	writeEvent outbox.Writer
}

// NewPaymentWebhookService returns a PaymentWebhookService.
func NewPaymentWebhookService(repo PaymentRepository, txPool postgres.Beginner, stock StockReleaser, log *slog.Logger) *PaymentWebhookService {
	return &PaymentWebhookService{repo: repo, txPool: txPool, stock: stock, log: log, now: time.Now, writeEvent: outbox.Add}
}

// decision is what the transaction decided; release is done after commit.
type decision struct {
	result  WebhookResult
	release *PaymentOrder
}

// Process records the event and applies it in one transaction (W3-04 steps 2–5), then returns stock to Redis
// for a FAILED payment after commit (step 6).
func (s *PaymentWebhookService) Process(ctx context.Context, ev PaymentEvent) (WebhookResult, error) {
	if err := ev.Validate(); err != nil {
		return WebhookResult{}, err
	}
	var d decision
	err := postgres.WithTx(ctx, s.txPool, func(tx pgx.Tx) error {
		var err error
		d, err = s.applyInTx(ctx, tx, s.repo.WithTx(tx), ev)
		return err
	})
	if err != nil {
		return WebhookResult{}, err
	}
	if d.release != nil {
		s.releaseStock(ctx, ev, *d.release)
	}
	s.log.Info("payment webhook processed", slog.String("event_id", ev.EventID), slog.String("event_status", ev.Status),
		slog.String("order_id", d.result.OrderID.String()), slog.String("outcome", string(d.result.Outcome)),
		slog.Bool("duplicate", d.result.Duplicate))
	return d.result, nil
}

func (s *PaymentWebhookService) applyInTx(ctx context.Context, tx pgx.Tx, repo PaymentRepository, ev PaymentEvent) (decision, error) {
	inserted, err := repo.InsertProcessedWebhook(ctx, ev)
	if err != nil {
		return decision{}, fmt.Errorf("record webhook: %w", err)
	}
	if !inserted {
		return decision{result: WebhookResult{Duplicate: true, OrderID: ev.OrderID}}, nil
	}

	ord, err := s.lockOrder(ctx, repo, ev)
	var d decision
	switch {
	case errors.Is(err, ErrNotFound):
		s.log.Warn("payment webhook for unknown order", slog.String("event_id", ev.EventID),
			slog.String("order_id", ev.OrderID.String()))
		d = decision{result: WebhookResult{Outcome: OutcomeUnknownOrder, OrderID: ev.OrderID}}
	case err != nil:
		return decision{}, err
	default:
		d, err = s.transition(ctx, tx, repo, ev, ord)
		if err != nil {
			return decision{}, err
		}
	}
	if err := repo.SetProcessedWebhookOutcome(ctx, ev.EventID, d.result.Outcome); err != nil {
		return decision{}, fmt.Errorf("record webhook outcome: %w", err)
	}
	return d, nil
}

// lockOrder resolves the order by payment_ref (step 3) and falls back to the signed order_id, because the
// webhook can arrive before checkout stored the reference (conflict C5).
func (s *PaymentWebhookService) lockOrder(ctx context.Context, repo PaymentRepository, ev PaymentEvent) (PaymentOrder, error) {
	ord, err := repo.LockOrderForPaymentByRef(ctx, ev.PaymentRef)
	if errors.Is(err, ErrNotFound) {
		ord, err = repo.LockOrderForPaymentByID(ctx, ev.OrderID)
	}
	return ord, err
}

// transition applies the state machine. Only PENDING_PAYMENT → PAID writes order.paid and only
// PENDING_PAYMENT → FAILED writes order.failed (decision C5): PAID_AFTER_EXPIRY and REFUND_REQUIRED have no
// stock behind them and must never produce tickets.
func (s *PaymentWebhookService) transition(ctx context.Context, tx pgx.Tx, repo PaymentRepository, ev PaymentEvent, ord PaymentOrder) (decision, error) {
	res := WebhookResult{OrderID: ord.ID}
	if reason := mismatch(ev, ord); reason != "" {
		s.log.Error("payment webhook does not match its order", slog.String("event_id", ev.EventID),
			slog.String("order_id", ord.ID.String()), slog.String("reason", reason))
		res.Outcome = OutcomeMismatch
		return decision{result: res}, nil
	}

	switch {
	case ord.Status == StatusPendingPayment && ev.Status == PaymentEventPaid:
		sold, err := repo.IncrementSoldWithinQuota(ctx, ord.CategoryID, ord.Qty)
		if err != nil {
			return decision{}, fmt.Errorf("finalise sold: %w", err)
		}
		if !sold {
			// Only reachable if Redis over-allocated (conflict C9). Selling would oversell, so nothing is sold;
			// the order stays PENDING_PAYMENT and expires normally.
			s.log.Error("payment received but category quota is exhausted; refund required",
				slog.String("event_id", ev.EventID), slog.String("order_id", ord.ID.String()))
			if err := repo.AttachPaymentRef(ctx, ord.ID, ev.PaymentRef); err != nil {
				return decision{}, err
			}
			res.Outcome = OutcomeRefundRequired
			return decision{result: res}, nil
		}
		if err := repo.TransitionOrder(ctx, ord.ID, StatusPendingPayment, StatusPaid, ev.PaymentRef, s.paidAt(ev)); err != nil {
			return decision{}, err
		}
		if err := writeSnapshotEvent(ctx, tx, s.writeEvent, repo.LoadOrderSnapshot, ord.ID, newOrderPaidEvent); err != nil {
			return decision{}, fmt.Errorf("write order.paid: %w", err)
		}
		res.Outcome = OutcomePaid
		return decision{result: res}, nil

	case ord.Status == StatusPendingPayment && ev.Status == PaymentEventFailed:
		if err := repo.TransitionOrder(ctx, ord.ID, StatusPendingPayment, StatusFailed, ev.PaymentRef, nil); err != nil {
			return decision{}, err
		}
		if err := writeSnapshotEvent(ctx, tx, s.writeEvent, repo.LoadOrderSnapshot, ord.ID, newOrderFailedEvent); err != nil {
			return decision{}, fmt.Errorf("write order.failed: %w", err)
		}
		res.Outcome = OutcomeFailed
		return decision{result: res, release: &ord}, nil

	case ord.Status == StatusExpired && ev.Status == PaymentEventPaid:
		// The sweeper already returned the stock; selling now could oversell. Flag for refund instead.
		if err := repo.TransitionOrder(ctx, ord.ID, StatusExpired, StatusPaidAfterExpiry, ev.PaymentRef, s.paidAt(ev)); err != nil {
			return decision{}, err
		}
		s.log.Warn("payment arrived after order expiry; refund required", slog.String("event_id", ev.EventID),
			slog.String("order_id", ord.ID.String()))
		res.Outcome = OutcomePaidAfterExpiry
		return decision{result: res}, nil

	case ord.Status == StatusFailed && ev.Status == PaymentEventPaid:
		s.log.Error("payment received for a failed order; refund required", slog.String("event_id", ev.EventID),
			slog.String("order_id", ord.ID.String()))
		res.Outcome = OutcomeRefundRequired
		return decision{result: res}, nil

	default:
		// PAID or PAID_AFTER_EXPIRY receiving anything, FAILED/EXPIRED receiving FAILED: order is final.
		res.Outcome = OutcomeIgnored
		return decision{result: res}, nil
	}
}

// mismatch returns why ev cannot belong to ord, or "" when it does. The payload is signed, but it is still
// checked against what the database knows instead of being trusted.
func mismatch(ev PaymentEvent, ord PaymentOrder) string {
	switch {
	case ord.ID != ev.OrderID:
		return "order_id differs from the order holding this payment_ref"
	case ord.PaymentRef != nil && *ord.PaymentRef != ev.PaymentRef:
		return "payment_ref differs from the order's reference"
	case ord.TotalIDR != ev.AmountIDR:
		return "amount differs from the order total"
	}
	return ""
}

func (s *PaymentWebhookService) paidAt(ev PaymentEvent) *time.Time {
	t := s.now().UTC()
	if ev.PaidAt != nil {
		t = ev.PaidAt.UTC()
	}
	return &t
}

func (s *PaymentWebhookService) releaseStock(ctx context.Context, ev PaymentEvent, ord PaymentOrder) {
	relCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), webhookReleaseTimeout)
	defer cancel()
	if _, _, err := s.stock.ReleaseOnce(relCtx, ord.CategoryID, ord.ReservationID, ord.Qty, ord.Quota); err != nil {
		// The order is FAILED in PostgreSQL, so reconciliation (W3-05) restores the counter.
		s.log.Error("return stock after failed payment", slog.String("event_id", ev.EventID),
			slog.String("order_id", ord.ID.String()), slog.String("error", err.Error()))
	}
}

// PaymentRepository implementation on top of the generated queries.

// PaymentRepositoryPostgres implements PaymentRepository.
type PaymentRepositoryPostgres struct {
	q *orderdb.Queries
}

// NewPaymentRepository returns a PostgreSQL PaymentRepository.
func NewPaymentRepository(db orderdb.DBTX) *PaymentRepositoryPostgres {
	return &PaymentRepositoryPostgres{q: orderdb.New(db)}
}

// WithTx binds the repository to tx.
func (r *PaymentRepositoryPostgres) WithTx(tx pgx.Tx) PaymentRepository {
	return &PaymentRepositoryPostgres{q: r.q.WithTx(tx)}
}

// InsertProcessedWebhook reports whether the event was new.
func (r *PaymentRepositoryPostgres) InsertProcessedWebhook(ctx context.Context, ev PaymentEvent) (bool, error) {
	n, err := r.q.InsertProcessedWebhook(ctx, orderdb.InsertProcessedWebhookParams{
		EventID: ev.EventID, PaymentRef: ev.PaymentRef, OrderID: ev.OrderID, EventStatus: ev.Status,
	})
	if err != nil {
		return false, fmt.Errorf("insert processed webhook: %w", err)
	}
	return n == 1, nil
}

// SetProcessedWebhookOutcome stores the outcome of an event inserted in the same transaction.
func (r *PaymentRepositoryPostgres) SetProcessedWebhookOutcome(ctx context.Context, eventID string, outcome WebhookOutcome) error {
	n, err := r.q.SetProcessedWebhookOutcome(ctx, orderdb.SetProcessedWebhookOutcomeParams{
		Outcome: pgtype.Text{String: string(outcome), Valid: true}, EventID: eventID,
	})
	if err != nil {
		return fmt.Errorf("set webhook outcome: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("webhook %q not recorded", eventID)
	}
	return nil
}

// LockOrderForPaymentByRef locks the order holding paymentRef.
func (r *PaymentRepositoryPostgres) LockOrderForPaymentByRef(ctx context.Context, paymentRef string) (PaymentOrder, error) {
	row, err := r.q.LockOrderForPaymentByRef(ctx, pgtype.Text{String: paymentRef, Valid: true})
	if err != nil {
		return PaymentOrder{}, mapPaymentLockErr(err)
	}
	return PaymentOrder{
		ID: row.ID, ReservationID: row.ReservationID, TotalIDR: row.TotalIdr, Status: Status(row.Status),
		PaymentRef: textPtr(row.PaymentRef), CategoryID: row.CategoryID, Qty: row.Qty, Quota: row.Quota,
	}, nil
}

// LockOrderForPaymentByID locks the order by ID.
func (r *PaymentRepositoryPostgres) LockOrderForPaymentByID(ctx context.Context, orderID uuid.UUID) (PaymentOrder, error) {
	row, err := r.q.LockOrderForPaymentByID(ctx, orderID)
	if err != nil {
		return PaymentOrder{}, mapPaymentLockErr(err)
	}
	return PaymentOrder{
		ID: row.ID, ReservationID: row.ReservationID, TotalIDR: row.TotalIdr, Status: Status(row.Status),
		PaymentRef: textPtr(row.PaymentRef), CategoryID: row.CategoryID, Qty: row.Qty, Quota: row.Quota,
	}, nil
}

// TransitionOrder moves a locked order from one status to another.
func (r *PaymentRepositoryPostgres) TransitionOrder(ctx context.Context, orderID uuid.UUID, from, to Status, paymentRef string, paidAt *time.Time) error {
	ts := pgtype.Timestamptz{}
	if paidAt != nil {
		ts = pgtype.Timestamptz{Time: *paidAt, Valid: true}
	}
	n, err := r.q.TransitionOrderForPayment(ctx, orderdb.TransitionOrderForPaymentParams{
		ToStatus: string(to), PaymentRef: pgtype.Text{String: paymentRef, Valid: true}, PaidAt: ts,
		ID: orderID, FromStatus: string(from),
	})
	if err != nil {
		return fmt.Errorf("transition order: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("order %s is no longer %s", orderID, from)
	}
	return nil
}

// AttachPaymentRef stores paymentRef if the order has none yet.
func (r *PaymentRepositoryPostgres) AttachPaymentRef(ctx context.Context, orderID uuid.UUID, paymentRef string) error {
	if _, err := r.q.AttachPaymentRef(ctx, orderdb.AttachPaymentRefParams{
		PaymentRef: pgtype.Text{String: paymentRef, Valid: true}, ID: orderID,
	}); err != nil {
		return fmt.Errorf("attach payment ref: %w", err)
	}
	return nil
}

// IncrementSoldWithinQuota adds qty to sold unless that would exceed quota.
func (r *PaymentRepositoryPostgres) IncrementSoldWithinQuota(ctx context.Context, categoryID uuid.UUID, qty int32) (bool, error) {
	n, err := r.q.IncrementSoldWithinQuota(ctx, orderdb.IncrementSoldWithinQuotaParams{Qty: qty, ID: categoryID})
	if err != nil {
		return false, fmt.Errorf("increment sold: %w", err)
	}
	return n == 1, nil
}

// LoadOrderSnapshot reads the order, its buyer's email and its items.
func (r *PaymentRepositoryPostgres) LoadOrderSnapshot(ctx context.Context, orderID uuid.UUID) (Snapshot, error) {
	return loadOrderSnapshot(ctx, r.q, orderID)
}

func mapPaymentLockErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrNotFound
	}
	return fmt.Errorf("lock order for payment: %w", err)
}

func textPtr(t pgtype.Text) *string {
	if !t.Valid {
		return nil
	}
	s := t.String
	return &s
}
