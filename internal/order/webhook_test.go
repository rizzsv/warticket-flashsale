package order

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// memPayments is an in-memory PaymentRepository. Concurrency and real locking are proven by the integration
// suite; this fake checks the decision table and error handling.
type memPayments struct {
	mu        sync.Mutex
	processed map[string]WebhookOutcome
	orders    map[uuid.UUID]*PaymentOrder
	sold      map[uuid.UUID]int32
	paidAt    map[uuid.UUID]*time.Time
	attached  int

	insertErr, outcomeErr, lockErr, transitionErr, attachErr, soldErr error
}

func newMemPayments() *memPayments {
	return &memPayments{
		processed: map[string]WebhookOutcome{}, orders: map[uuid.UUID]*PaymentOrder{},
		sold: map[uuid.UUID]int32{}, paidAt: map[uuid.UUID]*time.Time{},
	}
}

func (m *memPayments) WithTx(pgx.Tx) PaymentRepository { return m }

func (m *memPayments) InsertProcessedWebhook(_ context.Context, ev PaymentEvent) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.insertErr != nil {
		return false, m.insertErr
	}
	if _, ok := m.processed[ev.EventID]; ok {
		return false, nil
	}
	m.processed[ev.EventID] = ""
	return true, nil
}

func (m *memPayments) SetProcessedWebhookOutcome(_ context.Context, eventID string, outcome WebhookOutcome) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.outcomeErr != nil {
		return m.outcomeErr
	}
	m.processed[eventID] = outcome
	return nil
}

func (m *memPayments) LockOrderForPaymentByRef(_ context.Context, ref string) (PaymentOrder, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.lockErr != nil {
		return PaymentOrder{}, m.lockErr
	}
	for _, o := range m.orders {
		if o.PaymentRef != nil && *o.PaymentRef == ref {
			return *o, nil
		}
	}
	return PaymentOrder{}, ErrNotFound
}

func (m *memPayments) LockOrderForPaymentByID(_ context.Context, id uuid.UUID) (PaymentOrder, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.orders[id]
	if !ok {
		return PaymentOrder{}, ErrNotFound
	}
	return *o, nil
}

func (m *memPayments) TransitionOrder(_ context.Context, id uuid.UUID, from, to Status, ref string, paidAt *time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.transitionErr != nil {
		return m.transitionErr
	}
	o := m.orders[id]
	if o.Status != from {
		return fmt.Errorf("order is no longer %s", from)
	}
	o.Status, o.PaymentRef = to, &ref
	m.paidAt[id] = paidAt
	return nil
}

func (m *memPayments) AttachPaymentRef(_ context.Context, id uuid.UUID, ref string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.attachErr != nil {
		return m.attachErr
	}
	if o := m.orders[id]; o.PaymentRef == nil {
		o.PaymentRef = &ref
		m.attached++
	}
	return nil
}

func (m *memPayments) LoadOrderSnapshot(_ context.Context, id uuid.UUID) (Snapshot, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	o, ok := m.orders[id]
	if !ok {
		return Snapshot{}, ErrNotFound
	}
	return Snapshot{
		OrderID: o.ID, UserEmail: fakeBuyerEmail, ReservationID: o.ReservationID, Status: o.Status,
		TotalIDR: o.TotalIDR, PaymentRef: o.PaymentRef, PaidAt: m.paidAt[id],
		Items: []EventItem{{CategoryID: o.CategoryID, Qty: o.Qty, UnitPriceIDR: o.TotalIDR / int64(o.Qty)}},
	}, nil
}

func (m *memPayments) IncrementSoldWithinQuota(_ context.Context, categoryID uuid.UUID, qty int32) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.soldErr != nil {
		return false, m.soldErr
	}
	for _, o := range m.orders {
		if o.CategoryID == categoryID && m.sold[categoryID]+qty > o.Quota {
			return false, nil
		}
	}
	m.sold[categoryID] += qty
	return true, nil
}

type webhookFixture struct {
	store *memStore
	repo  *memPayments
	stock *fakeStock
	svc   *PaymentWebhookService
	order *PaymentOrder
	now   time.Time
}

func newWebhookFixture(status Status, refStored bool) *webhookFixture {
	repo := newMemPayments()
	ref := "pay_1"
	o := &PaymentOrder{
		ID: uuid.New(), ReservationID: uuid.New(), TotalIDR: 1_500_000, Status: status,
		CategoryID: uuid.New(), Qty: 2, Quota: 10,
	}
	if refStored {
		o.PaymentRef = &ref
	}
	repo.orders[o.ID] = o
	stock := &fakeStock{}
	store := newMemStore()
	svc := NewPaymentWebhookService(repo, store, stock, discardLogger())
	svc.writeEvent = store.writeEvent
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)
	svc.now = func() time.Time { return now }
	return &webhookFixture{store: store, repo: repo, stock: stock, svc: svc, order: o, now: now}
}

func (f *webhookFixture) event(status string) PaymentEvent {
	return PaymentEvent{EventID: uuid.NewString(), PaymentRef: "pay_1", OrderID: f.order.ID, Status: status, AmountIDR: f.order.TotalIDR}
}

func TestPaymentEventValidate(t *testing.T) {
	valid := PaymentEvent{EventID: "e", PaymentRef: "p", OrderID: uuid.New(), Status: PaymentEventPaid, AmountIDR: 1}
	if err := valid.Validate(); err != nil {
		t.Fatalf("valid event: %v", err)
	}
	long := string(make([]byte, maxEventFieldLen+1))
	for name, mut := range map[string]func(*PaymentEvent){
		"no event_id":     func(e *PaymentEvent) { e.EventID = "" },
		"long event_id":   func(e *PaymentEvent) { e.EventID = long },
		"no payment_ref":  func(e *PaymentEvent) { e.PaymentRef = "" },
		"long ref":        func(e *PaymentEvent) { e.PaymentRef = long },
		"nil order":       func(e *PaymentEvent) { e.OrderID = uuid.Nil },
		"unknown status":  func(e *PaymentEvent) { e.Status = "REFUNDED" },
		"zero amount":     func(e *PaymentEvent) { e.AmountIDR = 0 },
		"negative amount": func(e *PaymentEvent) { e.AmountIDR = -5 },
	} {
		ev := valid
		mut(&ev)
		if err := ev.Validate(); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("%s: err = %v, want ErrInvalidEvent", name, err)
		}
	}
	f := newWebhookFixture(StatusPendingPayment, true)
	if _, err := f.svc.Process(context.Background(), PaymentEvent{}); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("Process must validate: %v", err)
	}
}

// The full transition table of W3-04 (docs/design/reservation-flow.md).
func TestPaymentWebhookTransitionTable(t *testing.T) {
	cases := []struct {
		from       Status
		event      string
		want       WebhookOutcome
		wantStatus Status
		wantSold   int32
		releases   int
	}{
		{StatusPendingPayment, PaymentEventPaid, OutcomePaid, StatusPaid, 2, 0},
		{StatusPendingPayment, PaymentEventFailed, OutcomeFailed, StatusFailed, 0, 1},
		{StatusExpired, PaymentEventPaid, OutcomePaidAfterExpiry, StatusPaidAfterExpiry, 0, 0},
		{StatusExpired, PaymentEventFailed, OutcomeIgnored, StatusExpired, 0, 0},
		{StatusPaid, PaymentEventPaid, OutcomeIgnored, StatusPaid, 0, 0},
		{StatusPaid, PaymentEventFailed, OutcomeIgnored, StatusPaid, 0, 0},
		{StatusFailed, PaymentEventPaid, OutcomeRefundRequired, StatusFailed, 0, 0},
		{StatusFailed, PaymentEventFailed, OutcomeIgnored, StatusFailed, 0, 0},
		{StatusPaidAfterExpiry, PaymentEventPaid, OutcomeIgnored, StatusPaidAfterExpiry, 0, 0},
	}
	for _, c := range cases {
		t.Run(string(c.from)+"+"+c.event, func(t *testing.T) {
			f := newWebhookFixture(c.from, true)
			ev := f.event(c.event)
			res, err := f.svc.Process(context.Background(), ev)
			if err != nil {
				t.Fatal(err)
			}
			if res.Duplicate || res.Outcome != c.want || res.OrderID != f.order.ID {
				t.Fatalf("result %+v, want outcome %s", res, c.want)
			}
			if f.order.Status != c.wantStatus || f.repo.sold[f.order.CategoryID] != c.wantSold {
				t.Fatalf("status %s sold %d, want %s %d", f.order.Status, f.repo.sold[f.order.CategoryID], c.wantStatus, c.wantSold)
			}
			if len(f.stock.released) != c.releases {
				t.Fatalf("releases %d, want %d", len(f.stock.released), c.releases)
			}
			if f.repo.processed[ev.EventID] != c.want {
				t.Fatalf("recorded outcome %q", f.repo.processed[ev.EventID])
			}
			if c.want == OutcomePaid || c.want == OutcomePaidAfterExpiry {
				if at := f.repo.paidAt[f.order.ID]; at == nil || !at.Equal(f.now) {
					t.Fatalf("paid_at = %v, want the processing time %v", at, f.now)
				}
			}
		})
	}
}

func TestPaymentWebhookDuplicateChangesNothing(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, true)
	ev := f.event(PaymentEventFailed)
	if _, err := f.svc.Process(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	res, err := f.svc.Process(context.Background(), ev)
	if err != nil || !res.Duplicate || res.Outcome != "" {
		t.Fatalf("second delivery: %+v %v", res, err)
	}
	if len(f.stock.released) != 1 {
		t.Fatalf("duplicate released stock again: %d", len(f.stock.released))
	}
}

func TestPaymentWebhookUsesGatewayPaidAt(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, true)
	ev := f.event(PaymentEventPaid)
	at := time.Date(2026, 12, 16, 9, 59, 0, 0, time.FixedZone("WIB", 7*3600))
	ev.PaidAt = &at
	if _, err := f.svc.Process(context.Background(), ev); err != nil {
		t.Fatal(err)
	}
	if got := f.repo.paidAt[f.order.ID]; got == nil || !got.Equal(at) || got.Location() != time.UTC {
		t.Fatalf("paid_at = %v, want %v in UTC", got, at)
	}
}

// Conflict C5: the reference is not stored yet; the order is found by the signed order_id and gets it.
func TestPaymentWebhookFallsBackToOrderID(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, false)
	res, err := f.svc.Process(context.Background(), f.event(PaymentEventPaid))
	if err != nil || res.Outcome != OutcomePaid {
		t.Fatalf("%+v %v", res, err)
	}
	if f.order.PaymentRef == nil || *f.order.PaymentRef != "pay_1" {
		t.Fatalf("payment_ref not attached: %v", f.order.PaymentRef)
	}
}

func TestPaymentWebhookMismatchAndUnknown(t *testing.T) {
	cases := map[string]func(f *webhookFixture) PaymentEvent{
		"amount": func(f *webhookFixture) PaymentEvent {
			ev := f.event(PaymentEventPaid)
			ev.AmountIDR++
			return ev
		},
		"order_id": func(f *webhookFixture) PaymentEvent {
			other := &PaymentOrder{ID: uuid.New(), Status: StatusPendingPayment, TotalIDR: f.order.TotalIDR}
			f.repo.orders[other.ID] = other
			ev := f.event(PaymentEventPaid)
			ev.OrderID = other.ID
			return ev
		},
		"payment_ref": func(f *webhookFixture) PaymentEvent {
			ev := f.event(PaymentEventPaid)
			ev.PaymentRef = "pay_other" // not stored anywhere: falls back to order_id, whose ref differs
			return ev
		},
	}
	for name, mk := range cases {
		t.Run(name, func(t *testing.T) {
			f := newWebhookFixture(StatusPendingPayment, true)
			res, err := f.svc.Process(context.Background(), mk(f))
			if err != nil || res.Outcome != OutcomeMismatch {
				t.Fatalf("%+v %v", res, err)
			}
			if f.order.Status != StatusPendingPayment || len(f.repo.sold) != 0 {
				t.Fatalf("order changed: %s", f.order.Status)
			}
		})
	}

	f := newWebhookFixture(StatusPendingPayment, true)
	ev := f.event(PaymentEventPaid)
	ev.PaymentRef, ev.OrderID = "pay_unknown", uuid.New()
	res, err := f.svc.Process(context.Background(), ev)
	if err != nil || res.Outcome != OutcomeUnknownOrder || res.OrderID != ev.OrderID {
		t.Fatalf("unknown order: %+v %v", res, err)
	}
	if f.repo.processed[ev.EventID] != OutcomeUnknownOrder {
		t.Fatal("unknown order outcome not recorded")
	}
}

// Conflict C9: selling would exceed quota → nothing sold, refund flagged, reference kept for the refund.
func TestPaymentWebhookQuotaGuard(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, false)
	f.repo.sold[f.order.CategoryID] = f.order.Quota - 1
	res, err := f.svc.Process(context.Background(), f.event(PaymentEventPaid))
	if err != nil || res.Outcome != OutcomeRefundRequired {
		t.Fatalf("%+v %v", res, err)
	}
	if f.order.Status != StatusPendingPayment || f.repo.sold[f.order.CategoryID] != f.order.Quota-1 || f.repo.attached != 1 {
		t.Fatalf("status %s sold %d attached %d", f.order.Status, f.repo.sold[f.order.CategoryID], f.repo.attached)
	}
}

func TestPaymentWebhookRepositoryErrorsAbort(t *testing.T) {
	cases := map[string]struct {
		set    func(*memPayments)
		status Status
		event  string
	}{
		"insert":      {func(m *memPayments) { m.insertErr = errBoom }, StatusPendingPayment, PaymentEventPaid},
		"lock":        {func(m *memPayments) { m.lockErr = errBoom }, StatusPendingPayment, PaymentEventPaid},
		"sold":        {func(m *memPayments) { m.soldErr = errBoom }, StatusPendingPayment, PaymentEventPaid},
		"transition":  {func(m *memPayments) { m.transitionErr = errBoom }, StatusPendingPayment, PaymentEventPaid},
		"fail":        {func(m *memPayments) { m.transitionErr = errBoom }, StatusPendingPayment, PaymentEventFailed},
		"late":        {func(m *memPayments) { m.transitionErr = errBoom }, StatusExpired, PaymentEventPaid},
		"outcome":     {func(m *memPayments) { m.outcomeErr = errBoom }, StatusPaid, PaymentEventPaid},
		"attach":      {func(m *memPayments) { m.attachErr = errBoom }, StatusPendingPayment, PaymentEventPaid},
		"outcome-new": {func(m *memPayments) { m.outcomeErr = errBoom }, StatusPendingPayment, PaymentEventFailed},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newWebhookFixture(c.status, true)
			if name == "attach" {
				f.repo.sold[f.order.CategoryID] = f.order.Quota
			}
			c.set(f.repo)
			if _, err := f.svc.Process(context.Background(), f.event(c.event)); !errors.Is(err, errBoom) {
				t.Fatalf("err = %v, want repository error", err)
			}
			if len(f.stock.released) != 0 {
				t.Fatal("stock released although the transaction failed")
			}
		})
	}
	f := newWebhookFixture(StatusPendingPayment, true)
	f.svc.txPool = &memStore{beginErr: errBoom}
	if _, err := f.svc.Process(context.Background(), f.event(PaymentEventPaid)); !errors.Is(err, errBoom) {
		t.Fatalf("begin error: %v", err)
	}
}

// A Redis failure after FAILED commits is logged, not returned: the webhook was processed and the gateway must
// not retry it; reconciliation restores the counter.
func TestPaymentWebhookReleaseErrorDoesNotFailDelivery(t *testing.T) {
	f := newWebhookFixture(StatusPendingPayment, true)
	f.stock.err = errBoom
	res, err := f.svc.Process(context.Background(), f.event(PaymentEventFailed))
	if err != nil || res.Outcome != OutcomeFailed || f.order.Status != StatusFailed {
		t.Fatalf("%+v %v", res, err)
	}
}
