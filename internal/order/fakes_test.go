package order

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
)

// memStore is an in-memory model of the checkout tables. Transactions are serialised (like row locks on
// a single reservation) and rollback restores a snapshot, so "no order is formed" can be asserted.
type memStore struct {
	txMu sync.Mutex // held for the whole lifetime of an open transaction
	mu   sync.Mutex // guards the maps

	inTx atomic.Bool

	reservations map[uuid.UUID]LockedReservation
	categories   map[uuid.UUID]CategoryPricing
	orders       map[uuid.UUID]Order
	items        map[uuid.UUID]Item

	snapReservations map[uuid.UUID]LockedReservation
	snapOrders       map[uuid.UUID]Order
	snapItems        map[uuid.UUID]Item

	createOrderErr error
	createItemErr  error
	setRefErr      error
	beginErr       error
}

func newMemStore() *memStore {
	return &memStore{
		reservations: map[uuid.UUID]LockedReservation{},
		categories:   map[uuid.UUID]CategoryPricing{},
		orders:       map[uuid.UUID]Order{},
		items:        map[uuid.UUID]Item{},
	}
}

func (s *memStore) BeginTx(_ context.Context, _ pgx.TxOptions) (pgx.Tx, error) {
	if s.beginErr != nil {
		return nil, s.beginErr
	}
	s.txMu.Lock()
	s.mu.Lock()
	s.snapReservations = maps.Clone(s.reservations)
	s.snapOrders = maps.Clone(s.orders)
	s.snapItems = maps.Clone(s.items)
	s.mu.Unlock()
	s.inTx.Store(true)
	return &memTx{s: s}, nil
}

type memTx struct {
	pgx.Tx
	s      *memStore
	closed bool
}

func (t *memTx) Commit(context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	t.s.inTx.Store(false)
	t.s.txMu.Unlock()
	return nil
}

func (t *memTx) Rollback(context.Context) error {
	if t.closed {
		return pgx.ErrTxClosed
	}
	t.closed = true
	t.s.mu.Lock()
	t.s.reservations = t.s.snapReservations
	t.s.orders = t.s.snapOrders
	t.s.items = t.s.snapItems
	t.s.mu.Unlock()
	t.s.inTx.Store(false)
	t.s.txMu.Unlock()
	return nil
}

func (s *memStore) orderCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.orders)
}

func (s *memStore) reservation(id uuid.UUID) LockedReservation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.reservations[id]
}

func (s *memStore) onlyOrder() (Order, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, o := range s.orders {
		return o, true
	}
	return Order{}, false
}

// memRepo implements Repository on memStore. WithTx shares state: the transaction boundary is modelled
// by memStore's lock and snapshot.
type memRepo struct{ s *memStore }

func (r *memRepo) WithTx(pgx.Tx) Repository { return r }

func (r *memRepo) CreateOrder(_ context.Context, in CreateOrderInput) (Order, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if r.s.createOrderErr != nil {
		return Order{}, r.s.createOrderErr
	}
	for _, o := range r.s.orders {
		if o.ReservationID == in.ReservationID {
			return Order{}, ErrDuplicateReservation
		}
	}
	o := Order{
		ID: in.ID, UserID: in.UserID, ReservationID: in.ReservationID, TotalIDR: in.TotalIDR,
		Status: StatusPendingPayment, Version: 1, PayBefore: in.PayBefore, CheckoutKey: in.CheckoutKey,
	}
	r.s.orders[o.ID] = o
	return o, nil
}

func (r *memRepo) CreateOrderItem(_ context.Context, in CreateOrderItemInput) (Item, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if r.s.createItemErr != nil {
		return Item{}, r.s.createItemErr
	}
	it := Item(in)
	r.s.items[it.ID] = it
	return it, nil
}

func (r *memRepo) GetOrderByID(_ context.Context, id uuid.UUID) (Order, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	o, ok := r.s.orders[id]
	if !ok {
		return Order{}, ErrNotFound
	}
	return o, nil
}

func (r *memRepo) GetOrderByReservationID(_ context.Context, reservationID uuid.UUID) (Order, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	for _, o := range r.s.orders {
		if o.ReservationID == reservationID {
			return o, nil
		}
	}
	return Order{}, ErrNotFound
}

func (r *memRepo) SetPaymentRef(_ context.Context, orderID uuid.UUID, ref string) (Order, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	if r.s.setRefErr != nil {
		return Order{}, r.s.setRefErr
	}
	o, ok := r.s.orders[orderID]
	if !ok || o.Status != StatusPendingPayment || (o.PaymentRef != nil && *o.PaymentRef != ref) {
		return Order{}, ErrNotPending
	}
	o.PaymentRef = &ref
	r.s.orders[orderID] = o
	return o, nil
}

func (r *memRepo) LockReservationForCheckout(_ context.Context, id, userID uuid.UUID) (LockedReservation, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	resv, ok := r.s.reservations[id]
	if !ok || resv.UserID != userID {
		return LockedReservation{}, ErrNotFound
	}
	return resv, nil
}

func (r *memRepo) MarkReservationConverted(_ context.Context, id uuid.UUID) (bool, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	resv, ok := r.s.reservations[id]
	if !ok || resv.Status != "HELD" {
		return false, nil
	}
	resv.Status = "CONVERTED"
	r.s.reservations[id] = resv
	return true, nil
}

func (r *memRepo) GetCategoryPricing(_ context.Context, id uuid.UUID) (CategoryPricing, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	c, ok := r.s.categories[id]
	if !ok {
		return CategoryPricing{}, ErrNotFound
	}
	return c, nil
}

func (r *memRepo) ListExpiredPendingForUpdate(_ context.Context, now time.Time, limit int32) ([]ExpiredOrder, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	var out []ExpiredOrder
	for _, o := range r.s.orders {
		if o.Status != StatusPendingPayment || !o.PayBefore.Before(now) {
			continue
		}
		resv := r.s.reservations[o.ReservationID]
		out = append(out, ExpiredOrder{
			ID: o.ID, ReservationID: o.ReservationID, CategoryID: resv.CategoryID,
			Qty: resv.Qty, Quota: r.s.categories[resv.CategoryID].Quota,
		})
		if len(out) >= int(limit) {
			break
		}
	}
	return out, nil
}

func (r *memRepo) MarkExpired(_ context.Context, id uuid.UUID) (bool, error) {
	r.s.mu.Lock()
	defer r.s.mu.Unlock()
	o, ok := r.s.orders[id]
	if !ok || o.Status != StatusPendingPayment {
		return false, nil
	}
	o.Status = StatusExpired
	r.s.orders[id] = o
	return true, nil
}

// fakePayments records calls and whether a database transaction was open at call time.
type fakePayments struct {
	store *memStore

	mu           sync.Mutex
	calls        []payment.IntentRequest
	calledInTx   atomic.Int32
	err          error
	refForOrder  func(uuid.UUID) string
	failNextOnly bool
}

func (p *fakePayments) CreateIntent(_ context.Context, req payment.IntentRequest) (payment.Intent, error) {
	if p.store != nil && p.store.inTx.Load() {
		p.calledInTx.Add(1)
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, req)
	if p.err != nil {
		err := p.err
		if p.failNextOnly {
			p.err = nil
		}
		return payment.Intent{}, err
	}
	ref := "pay_" + req.OrderID.String()
	if p.refForOrder != nil {
		ref = p.refForOrder(req.OrderID)
	}
	return payment.Intent{PaymentRef: ref}, nil
}

func (p *fakePayments) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

// fakeStock records ReleaseOnce calls with per-reservation idempotency like release_once.lua.
type fakeStock struct {
	mu       sync.Mutex
	released map[uuid.UUID]int32 // reservation -> qty
	err      error
}

func (f *fakeStock) ReleaseOnce(_ context.Context, _, reservationID uuid.UUID, qty, _ int32) (int32, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, false, f.err
	}
	if f.released == nil {
		f.released = map[uuid.UUID]int32{}
	}
	if _, done := f.released[reservationID]; done {
		return 0, false, nil
	}
	f.released[reservationID] = qty
	return 0, true, nil
}

var errBoom = errors.New("boom")

func discardLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }
