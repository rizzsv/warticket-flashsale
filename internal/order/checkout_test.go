package order

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/order/payment"
)

const testCallbackURL = "http://api.test/v1/webhooks/payment"

type checkoutFixture struct {
	store    *memStore
	payments *fakePayments
	svc      *CheckoutService
	now      time.Time
	userID   uuid.UUID
	resvID   uuid.UUID
	catID    uuid.UUID
}

func newCheckoutFixture(t *testing.T) *checkoutFixture {
	t.Helper()
	store := newMemStore()
	pays := &fakePayments{store: store}
	now := time.Date(2026, 12, 16, 10, 0, 0, 0, time.UTC)

	f := &checkoutFixture{
		store: store, payments: pays, now: now,
		userID: uuid.New(), resvID: uuid.New(), catID: uuid.New(),
	}
	store.categories[f.catID] = CategoryPricing{ID: f.catID, PriceIDR: 750_000, Quota: 100}
	store.reservations[f.resvID] = LockedReservation{
		ID: f.resvID, UserID: f.userID, EventID: uuid.New(), CategoryID: f.catID,
		Qty: 3, Status: "HELD", ExpiresAt: now.Add(2 * time.Minute),
	}

	f.svc = NewCheckoutService(&memRepo{s: store}, store, pays, CheckoutConfig{
		PaymentTTL: 15 * time.Minute, CallbackURL: testCallbackURL,
	}, discardLogger())
	f.svc.nowFn = func() time.Time { return f.now }
	f.svc.writeEvent = store.writeEvent
	t.Cleanup(func() {
		if n := pays.calledInTx.Load(); n != 0 {
			t.Errorf("payment gateway was called %d time(s) while a DB transaction was open", n)
		}
	})
	return f
}

func (f *checkoutFixture) checkout(key string) (CheckoutResult, error) {
	return f.svc.Checkout(context.Background(), f.userID, f.resvID, key)
}

func TestCheckoutValidReservationCreatesPendingOrderAndConvertsReservation(t *testing.T) {
	f := newCheckoutFixture(t)
	key := uuid.NewString()

	res, err := f.checkout(key)
	if err != nil {
		t.Fatalf("checkout: %v", err)
	}

	if res.Status != StatusPendingPayment {
		t.Fatalf("status = %s, want PENDING_PAYMENT", res.Status)
	}
	if want := int64(3 * 750_000); res.Amount != want {
		t.Fatalf("amount = %d, want %d (price from DB x qty)", res.Amount, want)
	}
	if !res.PayBefore.Equal(f.now.Add(15 * time.Minute)) {
		t.Fatalf("pay_before = %s, want now+15m", res.PayBefore)
	}
	if res.PaymentRef == nil || *res.PaymentRef != "pay_"+res.OrderID.String() {
		t.Fatalf("payment_ref = %v, want gateway reference", res.PaymentRef)
	}
	if got := f.store.reservation(f.resvID).Status; got != "CONVERTED" {
		t.Fatalf("reservation status = %s, want CONVERTED", got)
	}

	ord, ok := f.store.onlyOrder()
	if !ok || ord.ID != res.OrderID || ord.CheckoutKey != key || ord.PaymentRef == nil {
		t.Fatalf("persisted order mismatch: %+v", ord)
	}
	if len(f.store.items) != 1 {
		t.Fatalf("want exactly one order item, got %d", len(f.store.items))
	}
	for _, it := range f.store.items {
		if it.OrderID != ord.ID || it.Qty != 3 || it.UnitPriceIDR != 750_000 || it.CategoryID != f.catID {
			t.Fatalf("order item mismatch: %+v", it)
		}
	}

	if f.payments.callCount() != 1 {
		t.Fatalf("payment intent calls = %d, want 1", f.payments.callCount())
	}
	call := f.payments.calls[0]
	if call.OrderID != res.OrderID || call.AmountIDR != res.Amount || call.CallbackURL != testCallbackURL {
		t.Fatalf("intent request mismatch: %+v", call)
	}
}

func TestCheckoutExpiredReservationReturnsExpiredAndCreatesNoOrder(t *testing.T) {
	cases := map[string]func(f *checkoutFixture){
		"deadline passed but sweeper not run yet": func(f *checkoutFixture) {
			r := f.store.reservations[f.resvID]
			r.ExpiresAt = f.now
			f.store.reservations[f.resvID] = r
		},
		"sweeper already marked EXPIRED": func(f *checkoutFixture) {
			r := f.store.reservations[f.resvID]
			r.Status = "EXPIRED"
			f.store.reservations[f.resvID] = r
		},
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newCheckoutFixture(t)
			mutate(f)
			before := f.store.reservation(f.resvID).Status

			_, err := f.checkout(uuid.NewString())
			if !errors.Is(err, ErrReservationExpired) {
				t.Fatalf("err = %v, want ErrReservationExpired", err)
			}
			if f.store.orderCount() != 0 || len(f.store.items) != 0 {
				t.Fatalf("no order may be created, got %d orders", f.store.orderCount())
			}
			if got := f.store.reservation(f.resvID).Status; got != before {
				t.Fatalf("reservation status changed %s -> %s", before, got)
			}
			if f.payments.callCount() != 0 {
				t.Fatal("payment gateway must not be called")
			}
		})
	}
}

func TestCheckoutForeignAndMissingReservationsAreIndistinguishable(t *testing.T) {
	f := newCheckoutFixture(t)

	_, errForeign := f.svc.Checkout(context.Background(), uuid.New(), f.resvID, uuid.NewString())
	_, errMissing := f.svc.Checkout(context.Background(), f.userID, uuid.New(), uuid.NewString())

	if !errors.Is(errForeign, ErrReservationNotFound) || !errors.Is(errMissing, ErrReservationNotFound) {
		t.Fatalf("both must be ErrReservationNotFound: foreign=%v missing=%v", errForeign, errMissing)
	}
	if errForeign.Error() != errMissing.Error() {
		t.Fatalf("errors must not reveal existence: %q vs %q", errForeign, errMissing)
	}
	if got := f.store.reservation(f.resvID).Status; got != "HELD" || f.store.orderCount() != 0 {
		t.Fatalf("foreign checkout must not mutate: status=%s orders=%d", got, f.store.orderCount())
	}
}

func TestCheckoutTwiceWithDifferentKeysSecondConflicts(t *testing.T) {
	f := newCheckoutFixture(t)

	first, err := f.checkout(uuid.NewString())
	if err != nil {
		t.Fatalf("first checkout: %v", err)
	}
	_, err = f.checkout(uuid.NewString())
	if !errors.Is(err, ErrAlreadyCheckedOut) {
		t.Fatalf("second checkout err = %v, want ErrAlreadyCheckedOut", err)
	}
	if f.store.orderCount() != 1 {
		t.Fatalf("orders = %d, want 1", f.store.orderCount())
	}
	if ord, _ := f.store.onlyOrder(); ord.ID != first.OrderID {
		t.Fatal("the original order must be untouched")
	}
	if f.payments.callCount() != 1 {
		t.Fatalf("payment intent calls = %d, want 1", f.payments.callCount())
	}
}

func TestCheckoutUniqueViolationIsConflictAndRollsBack(t *testing.T) {
	f := newCheckoutFixture(t)
	// Simulates the orders.reservation_id UNIQUE constraint firing (e.g. idempotency bypassed).
	f.store.createOrderErr = ErrDuplicateReservation

	_, err := f.checkout(uuid.NewString())
	if !errors.Is(err, ErrAlreadyCheckedOut) {
		t.Fatalf("err = %v, want ErrAlreadyCheckedOut", err)
	}
	if got := f.store.reservation(f.resvID).Status; got != "HELD" {
		t.Fatalf("reservation must stay HELD after rollback, got %s", got)
	}
}

func TestCheckoutConcurrentDifferentKeysProduceExactlyOneOrder(t *testing.T) {
	f := newCheckoutFixture(t)

	const n = 25
	var ok, conflict, other atomic.Int32
	var wg sync.WaitGroup
	start := make(chan struct{})
	wg.Add(n)
	for range n {
		go func() {
			defer wg.Done()
			<-start
			_, err := f.checkout(uuid.NewString())
			switch {
			case err == nil:
				ok.Add(1)
			case errors.Is(err, ErrAlreadyCheckedOut):
				conflict.Add(1)
			default:
				other.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if ok.Load() != 1 || conflict.Load() != n-1 || other.Load() != 0 {
		t.Fatalf("ok=%d conflict=%d other=%d, want 1/%d/0", ok.Load(), conflict.Load(), other.Load(), n-1)
	}
	if f.store.orderCount() != 1 {
		t.Fatalf("orders = %d, want 1", f.store.orderCount())
	}
}

func TestCheckoutReleasedReservationIsNotActive(t *testing.T) {
	f := newCheckoutFixture(t)
	r := f.store.reservations[f.resvID]
	r.Status = "RELEASED"
	f.store.reservations[f.resvID] = r

	if _, err := f.checkout(uuid.NewString()); !errors.Is(err, ErrReservationNotActive) {
		t.Fatalf("err = %v, want ErrReservationNotActive", err)
	}
	if f.store.orderCount() != 0 {
		t.Fatal("no order may be created")
	}
}

func TestCheckoutPaymentFailureKeepsOrderAndSameKeyResumes(t *testing.T) {
	f := newCheckoutFixture(t)
	f.payments.err = payment.ErrUnavailable
	f.payments.failNextOnly = true
	key := uuid.NewString()

	_, err := f.checkout(key)
	var payErr *PaymentUnavailableError
	if !errors.As(err, &payErr) || !errors.Is(err, payment.ErrUnavailable) {
		t.Fatalf("err = %v, want PaymentUnavailableError wrapping ErrUnavailable", err)
	}
	ord, _ := f.store.onlyOrder()
	if payErr.OrderID != ord.ID || ord.Status != StatusPendingPayment || ord.PaymentRef != nil {
		t.Fatalf("order must be committed as PENDING_PAYMENT without ref: %+v", ord)
	}
	if got := f.store.reservation(f.resvID).Status; got != "CONVERTED" {
		t.Fatalf("reservation = %s, want CONVERTED (order holds the stock)", got)
	}

	// A different key is a different checkout: one order per reservation.
	if _, err := f.checkout(uuid.NewString()); !errors.Is(err, ErrAlreadyCheckedOut) {
		t.Fatalf("different key err = %v, want ErrAlreadyCheckedOut", err)
	}

	// The same key is the client's retry of the failed request: it resumes the same order.
	res, err := f.checkout(key)
	if err != nil {
		t.Fatalf("resume with same key: %v", err)
	}
	if res.OrderID != ord.ID || res.PaymentRef == nil {
		t.Fatalf("resume must return the same order with a payment ref: %+v", res)
	}
	if f.store.orderCount() != 1 {
		t.Fatalf("orders = %d, want 1", f.store.orderCount())
	}
}

func TestCheckoutResumeIsRefusedForOtherUsersAndClosedWindows(t *testing.T) {
	f := newCheckoutFixture(t)
	f.payments.err = payment.ErrUnavailable
	key := uuid.NewString()
	if _, err := f.checkout(key); err == nil {
		t.Fatal("expected payment failure")
	}
	f.payments.err = nil

	// Another user with the same key cannot even see the reservation.
	if _, err := f.svc.Checkout(context.Background(), uuid.New(), f.resvID, key); !errors.Is(err, ErrReservationNotFound) {
		t.Fatalf("foreign resume err = %v, want ErrReservationNotFound", err)
	}

	// Payment window closed: the order cannot be resumed.
	f.now = f.now.Add(16 * time.Minute)
	if _, err := f.checkout(key); !errors.Is(err, ErrReservationExpired) {
		t.Fatalf("late resume err = %v, want ErrReservationExpired", err)
	}
	if f.payments.callCount() != 1 {
		t.Fatalf("no further intent calls expected, got %d", f.payments.callCount())
	}
}

func TestCheckoutEmptyKeyNeverResumes(t *testing.T) {
	f := newCheckoutFixture(t)
	f.payments.err = payment.ErrUnavailable
	if _, err := f.checkout(""); err == nil {
		t.Fatal("expected payment failure")
	}
	f.payments.err = nil
	if _, err := f.checkout(""); !errors.Is(err, ErrAlreadyCheckedOut) {
		t.Fatalf("err = %v, want ErrAlreadyCheckedOut", err)
	}
}

func TestCheckoutInTxFailuresRollBackEverything(t *testing.T) {
	cases := map[string]func(s *memStore){
		"order item insert fails": func(s *memStore) { s.createItemErr = errBoom },
		"order insert fails":      func(s *memStore) { s.createOrderErr = errBoom },
		"category missing":        func(s *memStore) { s.categories = map[uuid.UUID]CategoryPricing{} },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			f := newCheckoutFixture(t)
			mutate(f.store)

			if _, err := f.checkout(uuid.NewString()); err == nil {
				t.Fatal("expected error")
			}
			if f.store.orderCount() != 0 || len(f.store.items) != 0 {
				t.Fatalf("rollback must discard order rows: orders=%d items=%d", f.store.orderCount(), len(f.store.items))
			}
			if got := f.store.reservation(f.resvID).Status; got != "HELD" {
				t.Fatalf("reservation must stay HELD, got %s", got)
			}
			if f.payments.callCount() != 0 {
				t.Fatal("gateway must not be called when the transaction fails")
			}
		})
	}
}

func TestCheckoutBeginFailureIsReturned(t *testing.T) {
	f := newCheckoutFixture(t)
	f.store.beginErr = errBoom
	if _, err := f.checkout(uuid.NewString()); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want begin error", err)
	}
}

func TestCheckoutOrderLeftPendingBeforeRefStoredIsNotPayable(t *testing.T) {
	f := newCheckoutFixture(t)
	f.store.setRefErr = ErrNotPending
	if _, err := f.checkout(uuid.NewString()); !errors.Is(err, ErrOrderNotPayable) {
		t.Fatalf("err = %v, want ErrOrderNotPayable", err)
	}

	f2 := newCheckoutFixture(t)
	f2.store.setRefErr = errBoom
	if _, err := f2.checkout(uuid.NewString()); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want storage error", err)
	}
}

func TestCheckoutRejectsOverflowingTotal(t *testing.T) {
	f := newCheckoutFixture(t)
	f.store.categories[f.catID] = CategoryPricing{ID: f.catID, PriceIDR: 1 << 62, Quota: 10}
	if _, err := f.checkout(uuid.NewString()); err == nil {
		t.Fatal("expected pricing overflow error")
	}
	if f.store.orderCount() != 0 {
		t.Fatal("no order may be created")
	}
}

func TestNewCheckoutServiceDefaults(t *testing.T) {
	svc := NewCheckoutService(&memRepo{s: newMemStore()}, newMemStore(), &fakePayments{}, CheckoutConfig{}, nil)
	if svc.paymentTTL != DefaultPaymentTTL || svc.log == nil || svc.nowFn == nil {
		t.Fatalf("unexpected defaults: ttl=%s", svc.paymentTTL)
	}
	if (&PaymentUnavailableError{OrderID: uuid.Nil, Err: errBoom}).Error() == "" {
		t.Fatal("error message must not be empty")
	}
}

// Conflict C5: the payment webhook reaches the order before checkout stores the reference and moves it on.
// Checkout must report that order (with its real status), not 409 ORDER_NOT_PAYABLE.
func TestCheckoutWhenWebhookAlreadySettledTheOrder(t *testing.T) {
	for _, settled := range []Status{StatusPaid, StatusFailed} {
		t.Run(string(settled), func(t *testing.T) {
			f := newCheckoutFixture(t)
			f.payments.refForOrder = func(orderID uuid.UUID) string {
				ref := "pay_" + orderID.String()
				f.store.mu.Lock()
				o := f.store.orders[orderID]
				o.PaymentRef, o.Status = &ref, settled // what the webhook transaction committed
				f.store.orders[orderID] = o
				f.store.mu.Unlock()
				return ref
			}
			res, err := f.checkout(uuid.NewString())
			if err != nil {
				t.Fatalf("checkout: %v", err)
			}
			if res.Status != settled || res.PaymentRef == nil || *res.PaymentRef != "pay_"+res.OrderID.String() {
				t.Fatalf("result %+v, want status %s with the webhook's reference", res, settled)
			}
		})
	}

	// A different reference on the order is still a conflict.
	f := newCheckoutFixture(t)
	f.payments.refForOrder = func(orderID uuid.UUID) string {
		other := "pay_other"
		f.store.mu.Lock()
		o := f.store.orders[orderID]
		o.PaymentRef, o.Status = &other, StatusPaid
		f.store.orders[orderID] = o
		f.store.mu.Unlock()
		return "pay_" + orderID.String()
	}
	if _, err := f.checkout(uuid.NewString()); !errors.Is(err, ErrOrderNotPayable) {
		t.Fatalf("err = %v, want ErrOrderNotPayable", err)
	}
}
