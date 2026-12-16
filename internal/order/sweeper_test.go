package order

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

type sweeperFixture struct {
	store *memStore
	stock *fakeStock
	sw    *ExpirySweeper
	now   time.Time
	catID uuid.UUID
}

func newSweeperFixture(t *testing.T) *sweeperFixture {
	t.Helper()
	store := newMemStore()
	stock := &fakeStock{}
	f := &sweeperFixture{store: store, stock: stock, now: time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC), catID: uuid.New()}
	store.categories[f.catID] = CategoryPricing{ID: f.catID, PriceIDR: 100, Quota: 50}
	f.sw = NewExpirySweeper(&memRepo{s: store}, store, stock, time.Millisecond, 10, discardLogger())
	f.sw.nowFn = func() time.Time { return f.now }
	f.sw.writeEvent = store.writeEvent
	return f
}

func (f *sweeperFixture) addOrder(status Status, payBefore time.Time, qty int32) Order {
	resvID := uuid.New()
	f.store.reservations[resvID] = LockedReservation{ID: resvID, CategoryID: f.catID, Qty: qty, Status: "CONVERTED"}
	o := Order{ID: uuid.New(), ReservationID: resvID, Status: status, PayBefore: payBefore}
	f.store.orders[o.ID] = o
	return o
}

func TestExpirySweeperExpiresOnlyOverduePendingOrdersAndReleasesOnce(t *testing.T) {
	f := newSweeperFixture(t)
	overdue := f.addOrder(StatusPendingPayment, f.now.Add(-time.Second), 2)
	notYet := f.addOrder(StatusPendingPayment, f.now.Add(time.Minute), 1)
	paid := f.addOrder(StatusPaid, f.now.Add(-time.Hour), 3)

	res, err := f.sw.SweepOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.ExpiredCount != 1 || res.ReleasedCount != 1 || res.FailedReleaseCount != 0 {
		t.Fatalf("unexpected result %+v", res)
	}
	if f.store.orders[overdue.ID].Status != StatusExpired {
		t.Fatal("overdue order must be EXPIRED")
	}
	if f.store.orders[notYet.ID].Status != StatusPendingPayment || f.store.orders[paid.ID].Status != StatusPaid {
		t.Fatal("orders that are not overdue PENDING_PAYMENT must be untouched")
	}
	if f.stock.released[overdue.ReservationID] != 2 || len(f.stock.released) != 1 {
		t.Fatalf("stock must be released once for the overdue order: %v", f.stock.released)
	}

	// Second cycle: nothing left to expire, nothing released twice.
	res, err = f.sw.SweepOnce(context.Background())
	if err != nil || res.ExpiredCount != 0 || res.ReleasedCount != 0 {
		t.Fatalf("second sweep must be a no-op: %+v err=%v", res, err)
	}
}

func TestExpirySweeperReleaseFailureIsCountedAndRetryableByReconciliation(t *testing.T) {
	f := newSweeperFixture(t)
	f.addOrder(StatusPendingPayment, f.now.Add(-time.Second), 1)
	f.stock.err = errBoom

	res, err := f.sw.SweepOnce(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.ExpiredCount != 1 || res.FailedReleaseCount != 1 || res.ReleasedCount != 0 {
		t.Fatalf("unexpected result %+v", res)
	}
}

func TestExpirySweeperTxFailureReleasesNothing(t *testing.T) {
	f := newSweeperFixture(t)
	o := f.addOrder(StatusPendingPayment, f.now.Add(-time.Second), 1)
	f.store.beginErr = errBoom

	if _, err := f.sw.SweepOnce(context.Background()); !errors.Is(err, errBoom) {
		t.Fatalf("err = %v, want begin error", err)
	}
	if len(f.stock.released) != 0 || f.store.orders[o.ID].Status != StatusPendingPayment {
		t.Fatal("no stock may be released when the expiry was not committed")
	}
}

func TestExpirySweeperRunStopsOnCancel(t *testing.T) {
	f := newSweeperFixture(t)
	f.addOrder(StatusPendingPayment, f.now.Add(-time.Second), 1)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.sw.Run(ctx) }()

	deadline := time.After(2 * time.Second)
	for {
		f.stock.mu.Lock()
		n := len(f.stock.released)
		f.stock.mu.Unlock()
		if n == 1 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("Run never swept")
		case <-time.After(5 * time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run returned %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
}

func TestNewExpirySweeperDefaults(t *testing.T) {
	sw := NewExpirySweeper(&memRepo{s: newMemStore()}, newMemStore(), &fakeStock{}, 0, 0, nil)
	if sw.interval != defaultExpirySweepInterval || sw.batchSize != defaultExpirySweepBatch || sw.log == nil {
		t.Fatalf("unexpected defaults: %s %d", sw.interval, sw.batchSize)
	}
}
