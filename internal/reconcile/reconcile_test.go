package reconcile

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

var errBoom = errors.New("boom")

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

type fakeTx struct{ pgx.Tx }

func (fakeTx) Commit(context.Context) error   { return nil }
func (fakeTx) Rollback(context.Context) error { return nil }

type fakeBeginner struct{ err error }

func (b fakeBeginner) BeginTx(context.Context, pgx.TxOptions) (pgx.Tx, error) {
	if b.err != nil {
		return nil, b.err
	}
	return fakeTx{}, nil
}

// fakeRepo returns the expected values in order (the last one repeats).
type fakeRepo struct {
	mu          sync.Mutex
	expected    []Expected
	calls       int
	ids         []uuid.UUID
	locked      bool
	recorded    []Discrepancy
	expectedErr error
	listErr     error
	lockErr     error
	insertErr   error
	onRecord    chan struct{}
	active      bool
	activityErr error
}

func (r *fakeRepo) CategoryActivity(context.Context, uuid.UUID, time.Duration) (uuid.UUID, bool, error) {
	return uuid.Nil, r.active, r.activityErr
}

type fakeLocks struct {
	inFlight bool
	err      error
	asked    int
}

func (l *fakeLocks) ReservationsInFlight(context.Context, uuid.UUID) (bool, error) {
	l.asked++
	return l.inFlight, l.err
}

func (r *fakeRepo) WithTx(pgx.Tx) Repository { return r }

func (r *fakeRepo) ComputeExpectedStock(context.Context, uuid.UUID) (Expected, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.expectedErr != nil {
		return Expected{}, r.expectedErr
	}
	i := min(r.calls, len(r.expected)-1)
	r.calls++
	return r.expected[i], nil
}

func (r *fakeRepo) ListReconcilableCategoryIDs(context.Context) ([]uuid.UUID, error) {
	return r.ids, r.listErr
}

func (r *fakeRepo) TryLockCategory(context.Context, uuid.UUID) (bool, error) {
	if r.lockErr != nil {
		return false, r.lockErr
	}
	return !r.locked, nil
}

func (r *fakeRepo) InsertDiscrepancy(_ context.Context, d Discrepancy) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.insertErr != nil {
		return r.insertErr
	}
	r.recorded = append(r.recorded, d)
	if r.onRecord != nil {
		r.onRecord <- struct{}{}
	}
	return nil
}

// fakeStock returns observed values in order (the last one repeats); nil means the key is missing.
type fakeStock struct {
	mu        sync.Mutex
	observed  []*int32
	reads     int
	warmed    []int32
	warmTaken bool // another process set the key first
	adjusted  []int32
	getErr    error
	warmErr   error
	adjustErr error
}

func (s *fakeStock) GetRemaining(context.Context, uuid.UUID) (int32, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.getErr != nil {
		return 0, false, s.getErr
	}
	i := min(s.reads, len(s.observed)-1)
	s.reads++
	if s.observed[i] == nil {
		return 0, false, nil
	}
	return *s.observed[i], true, nil
}

func (s *fakeStock) WarmUp(_ context.Context, _ uuid.UUID, available int32) (bool, error) {
	if s.warmErr != nil {
		return false, s.warmErr
	}
	if s.warmTaken {
		return false, nil
	}
	s.warmed = append(s.warmed, available)
	return true, nil
}

func (s *fakeStock) Adjust(_ context.Context, _ uuid.UUID, delta, quota int32) (int32, error) {
	if s.adjustErr != nil {
		return 0, s.adjustErr
	}
	s.adjusted = append(s.adjusted, delta)
	cur := *s.observed[len(s.observed)-1]
	return min(max(cur+delta, 0), quota), nil
}

func i32(v int32) *int32 { return &v }

// quota 100, sold 20, held 10, pending 5 → expected 65.
var base = Expected{Quota: 100, Sold: 20, Held: 10, PendingPayment: 5}

func newSvc(repo *fakeRepo, st *fakeStock) *Service {
	return NewService(repo, fakeBeginner{}, st, &fakeLocks{}, discard())
}

func TestExpectedAvailable(t *testing.T) {
	for _, c := range []struct {
		e    Expected
		want int32
	}{
		{base, 65},
		{Expected{Quota: 10}, 10},
		{Expected{Quota: 10, Sold: 10}, 0},
		{Expected{Quota: 10, Sold: 8, Held: 3}, 0}, // over-allocated in PostgreSQL (C9): never negative
	} {
		if got := c.e.Available(); got != c.want {
			t.Errorf("%+v.Available() = %d, want %d", c.e, got, c.want)
		}
	}
	svc := newSvc(&fakeRepo{expected: []Expected{base}}, &fakeStock{})
	if got, err := svc.ExpectedAvailable(context.Background(), uuid.New()); err != nil || got != 65 {
		t.Fatalf("ExpectedAvailable = %d, %v", got, err)
	}
	if got, err := svc.ComputeExpectedStock(context.Background(), uuid.New()); err != nil || got != base {
		t.Fatalf("ComputeExpectedStock = %+v, %v", got, err)
	}
	svc = newSvc(&fakeRepo{expectedErr: errBoom}, &fakeStock{})
	if _, err := svc.ExpectedAvailable(context.Background(), uuid.New()); !errors.Is(err, errBoom) {
		t.Fatalf("error: %v", err)
	}
}

func TestReconcileInSync(t *testing.T) {
	repo, st := &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{i32(65)}}
	res, err := newSvc(repo, st).Reconcile(context.Background(), uuid.New(), ModeFix, SourceWorker)
	if err != nil || res.Action != ActionInSync || res.Difference != 0 || *res.Actual != 65 {
		t.Fatalf("%+v %v", res, err)
	}
	if len(repo.recorded) != 0 || len(st.adjusted) != 0 {
		t.Fatal("in-sync category must not be recorded or changed")
	}
}

// AC1: missing key → restored to expected (not quota − sold).
func TestReconcileWarmsUpMissingKey(t *testing.T) {
	repo, st := &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{nil}}
	res, err := newSvc(repo, st).Reconcile(context.Background(), uuid.New(), ModeReport, SourceWorker)
	if err != nil || res.Action != ActionWarmedUp || res.Actual != nil || *res.Applied != 65 {
		t.Fatalf("%+v %v", res, err)
	}
	if len(st.warmed) != 1 || st.warmed[0] != 65 {
		t.Fatalf("warmed %v, want [65]", st.warmed)
	}
	if len(repo.recorded) != 1 || repo.recorded[0].Action != ActionWarmedUp || repo.recorded[0].Source != SourceWorker {
		t.Fatalf("recorded %+v", repo.recorded)
	}
}

func TestReconcileMissingKeySetByAnotherProcess(t *testing.T) {
	// Someone else warmed it to the right value between our read and SET NX.
	repo, st := &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{nil, i32(65)}, warmTaken: true}
	res, err := newSvc(repo, st).Reconcile(context.Background(), uuid.New(), ModeReport, SourceWorker)
	if err != nil || res.Action != ActionInSync {
		t.Fatalf("%+v %v", res, err)
	}
	// ... and deleted again right away.
	st = &fakeStock{observed: []*int32{nil, nil}, warmTaken: true}
	res, err = newSvc(&fakeRepo{expected: []Expected{base}}, st).Reconcile(context.Background(), uuid.New(), ModeReport, SourceWorker)
	if err != nil || res.Action != ActionTransient {
		t.Fatalf("%+v %v", res, err)
	}
}

// AC2 (report half): a confirmed difference is logged and recorded, Redis untouched.
func TestReconcileReportsConfirmedDifference(t *testing.T) {
	for _, actual := range []int32{80, 50} { // too high and too low
		repo, st := &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{i32(actual)}}
		res, err := newSvc(repo, st).Reconcile(context.Background(), uuid.New(), ModeReport, SourceWorker)
		if err != nil || res.Action != ActionReported || res.Difference != actual-65 || res.Applied != nil {
			t.Fatalf("actual %d: %+v %v", actual, res, err)
		}
		if len(st.adjusted) != 0 || len(st.warmed) != 0 {
			t.Fatalf("report mode changed Redis: adjusted %v warmed %v", st.adjusted, st.warmed)
		}
		if len(repo.recorded) != 1 || repo.recorded[0].Action != ActionReported || *repo.recorded[0].Actual != actual {
			t.Fatalf("recorded %+v", repo.recorded)
		}
	}
}

// AC2 (fix half): a confirmed difference is corrected with a relative delta.
func TestReconcileFixAppliesDelta(t *testing.T) {
	for _, c := range []struct{ actual, delta int32 }{{80, -15}, {50, +15}} {
		repo, st := &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{i32(c.actual)}}
		res, err := newSvc(repo, st).Reconcile(context.Background(), uuid.New(), ModeFix, SourceAdmin)
		if err != nil || res.Action != ActionFixed || *res.Applied != 65 {
			t.Fatalf("actual %d: %+v %v", c.actual, res, err)
		}
		if len(st.adjusted) != 1 || st.adjusted[0] != c.delta {
			t.Fatalf("adjusted %v, want [%d]", st.adjusted, c.delta)
		}
		if len(repo.recorded) != 1 || repo.recorded[0].Action != ActionFixed || repo.recorded[0].Source != SourceAdmin {
			t.Fatalf("recorded %+v", repo.recorded)
		}
	}
}

// Operations in flight make the difference change between samples: nothing is done (pitfall of aggressive
// auto-fix overwriting a fresh decrement).
func TestReconcileTransientDifferenceIsSkipped(t *testing.T) {
	caughtUp := Expected{Quota: 100, Sold: 20, Held: 12, PendingPayment: 5}
	cases := map[string]struct {
		st       *fakeStock
		expected []Expected
	}{
		"redis moved":  {&fakeStock{observed: []*int32{i32(63), i32(61)}}, []Expected{base}},
		"key vanished": {&fakeStock{observed: []*int32{i32(63), nil}}, []Expected{base}},
		// A reservation decremented Redis before the first read and committed its HELD row before the second.
		"postgres caught up": {&fakeStock{observed: []*int32{i32(63)}}, []Expected{base, caughtUp}},
	}
	for name, c := range cases {
		repo := &fakeRepo{expected: c.expected}
		res, err := newSvc(repo, c.st).Reconcile(context.Background(), uuid.New(), ModeFix, SourceAdmin)
		if err != nil || res.Action != ActionTransient {
			t.Fatalf("%s: %+v %v", name, res, err)
		}
		if len(c.st.adjusted) != 0 || len(repo.recorded) != 0 {
			t.Fatalf("%s: transient difference acted on: adjusted %v recorded %v", name, c.st.adjusted, repo.recorded)
		}
	}
}

func TestReconcileLockedCategoryIsInProgress(t *testing.T) {
	repo, st := &fakeRepo{expected: []Expected{base}, locked: true}, &fakeStock{observed: []*int32{i32(80)}}
	if _, err := newSvc(repo, st).Reconcile(context.Background(), uuid.New(), ModeFix, SourceAdmin); !errors.Is(err, ErrInProgress) {
		t.Fatalf("err = %v, want ErrInProgress", err)
	}
	if st.reads != 0 {
		t.Fatal("must not read or change anything without the lock")
	}
}

func TestReconcileErrors(t *testing.T) {
	cases := map[string]func() (*fakeRepo, StockStore){
		"lock": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}, lockErr: errBoom}, &fakeStock{observed: []*int32{i32(1)}}
		},
		"redis": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}}, &fakeStock{getErr: errBoom}
		},
		"postgres": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expectedErr: errBoom}, &fakeStock{observed: []*int32{i32(1)}}
		},
		"warm up": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{nil}, warmErr: errBoom}
		},
		"adjust": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{i32(80)}, adjustErr: errBoom}
		},
		"record": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}, insertErr: errBoom}, &fakeStock{observed: []*int32{i32(80)}}
		},
		"activity": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}, activityErr: errBoom}, &fakeStock{observed: []*int32{i32(50)}}
		},
		"second sample": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}}, &failAfter{fakeStock: &fakeStock{observed: []*int32{i32(80)}}, okReads: 1}
		},
		"re-sample after lost warm-up": func() (*fakeRepo, StockStore) {
			return &fakeRepo{expected: []Expected{base}}, &failAfter{fakeStock: &fakeStock{observed: []*int32{nil}, warmTaken: true}, okReads: 1}
		},
	}
	for name, mk := range cases {
		repo, st := mk()
		svc := NewService(repo, fakeBeginner{}, st, &fakeLocks{}, discard())
		if _, err := svc.Reconcile(context.Background(), uuid.New(), ModeFix, SourceAdmin); !errors.Is(err, errBoom) {
			t.Errorf("%s: err = %v, want errBoom", name, err)
		}
	}
	svc := NewService(&fakeRepo{expected: []Expected{base}}, fakeBeginner{err: errBoom}, &fakeStock{}, nil, nil)
	if _, err := svc.Reconcile(context.Background(), uuid.New(), ModeReport, SourceAdmin); !errors.Is(err, errBoom) {
		t.Fatalf("begin: %v", err)
	}
}

type failAfter struct {
	*fakeStock
	okReads int
	n       int
}

func (f *failAfter) GetRemaining(ctx context.Context, id uuid.UUID) (int32, bool, error) {
	f.n++
	if f.n > f.okReads {
		return 0, false, errBoom
	}
	return f.fakeStock.GetRemaining(ctx, id)
}

func TestReconcileAllContinuesPastFailures(t *testing.T) {
	ok, locked := uuid.New(), uuid.New()
	repo := &fakeRepo{expected: []Expected{base}, ids: []uuid.UUID{ok, locked}}
	st := &fakeStock{observed: []*int32{i32(65)}}
	sum, err := newSvc(repo, st).ReconcileAll(context.Background(), ModeReport, SourceWorker)
	if err != nil || sum.Categories != 2 || sum.Actions[ActionInSync] != 2 {
		t.Fatalf("%+v %v", sum, err)
	}

	repo.locked = true
	sum, err = newSvc(repo, st).ReconcileAll(context.Background(), ModeReport, SourceWorker)
	if err != nil || sum.Actions[ActionSkipped] != 2 {
		t.Fatalf("locked: %+v %v", sum, err)
	}

	repo.locked, repo.expectedErr = false, errBoom
	sum, err = newSvc(repo, st).ReconcileAll(context.Background(), ModeReport, SourceWorker)
	if !errors.Is(err, errBoom) || sum.Errors != 2 || sum.Categories != 2 {
		t.Fatalf("failing: %+v %v", sum, err)
	}

	if _, err := newSvc(&fakeRepo{listErr: errBoom}, st).ReconcileAll(context.Background(), ModeReport, SourceWorker); !errors.Is(err, errBoom) {
		t.Fatalf("list: %v", err)
	}
}

// Step 5: a run at start, then one per interval, until the context ends.
func TestRunReconcilesAtStartupAndOnEveryTick(t *testing.T) {
	recorded := make(chan struct{})
	repo := &fakeRepo{expected: []Expected{base}, ids: []uuid.UUID{uuid.New()}, onRecord: recorded}
	svc := newSvc(repo, &fakeStock{observed: []*int32{nil}}) // the key stays missing: every run warms it up
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		svc.Run(ctx, time.Millisecond, ModeReport)
		close(done)
	}()
	timeout := time.After(5 * time.Second)
	for i := range 3 {
		select {
		case <-recorded:
		case <-timeout:
			t.Fatalf("only %d runs happened", i)
		}
	}
	cancel()
	// Drain a run that may be recording while Run notices the cancellation.
	for {
		select {
		case <-recorded:
			continue
		case <-done:
		}
		break
	}

	// A failing run is logged, not fatal; a non-positive interval falls back to one minute.
	ctx2, cancel2 := context.WithCancel(context.Background())
	cancel2()
	newSvc(&fakeRepo{listErr: errBoom}, &fakeStock{}).Run(ctx2, 0, ModeReport)
}

// Fix mode lowers at once but raises only when nothing is in flight (see the package comment).
func TestReconcileFixRaisesOnlyWhenQuiet(t *testing.T) {
	cases := []struct {
		name   string
		actual int32
		active bool
		locks  *fakeLocks
		want   Action
	}{
		{"lower while busy", 80, true, &fakeLocks{inFlight: true}, ActionFixed},
		{"raise when quiet", 50, false, &fakeLocks{}, ActionFixed},
		{"raise with recent db activity", 50, true, &fakeLocks{}, ActionDeferred},
		{"raise with a reservation in flight", 50, false, &fakeLocks{inFlight: true}, ActionDeferred},
		{"raise without a lock checker", 50, false, nil, ActionDeferred},
	}
	for _, c := range cases {
		repo, st := &fakeRepo{expected: []Expected{base}, active: c.active}, &fakeStock{observed: []*int32{i32(c.actual)}}
		var locks ReservationLocks
		if c.locks != nil {
			locks = c.locks
		}
		res, err := NewService(repo, fakeBeginner{}, st, locks, discard()).Reconcile(context.Background(), uuid.New(), ModeFix, SourceAdmin)
		if err != nil || res.Action != c.want {
			t.Fatalf("%s: %+v %v, want %s", c.name, res, err, c.want)
		}
		if c.want == ActionDeferred && (len(st.adjusted) != 0 || res.Applied != nil) {
			t.Fatalf("%s: deferred fix changed Redis", c.name)
		}
		if c.name == "lower while busy" && c.locks.asked != 0 {
			t.Fatalf("%s: lowering must not wait for quiet", c.name)
		}
		if len(repo.recorded) != 1 || repo.recorded[0].Action != c.want {
			t.Fatalf("%s: recorded %+v", c.name, repo.recorded)
		}
	}
	repo, st := &fakeRepo{expected: []Expected{base}}, &fakeStock{observed: []*int32{i32(50)}}
	if _, err := NewService(repo, fakeBeginner{}, st, &fakeLocks{err: errBoom}, discard()).
		Reconcile(context.Background(), uuid.New(), ModeFix, SourceAdmin); !errors.Is(err, errBoom) {
		t.Fatalf("lock scan error: %v", err)
	}
}
