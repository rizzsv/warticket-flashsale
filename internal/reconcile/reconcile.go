// Package reconcile keeps the Redis stock counters equal to what PostgreSQL, the system of record, says they
// must be (W3-05):
//
//	expected = quota − sold − Σqty(HELD reservations) − Σqty(PENDING_PAYMENT orders)
//
// A missing counter (Redis restarted without its data) is restored with SET NX. A counter that differs is
// reported (log WARN + a stock_discrepancies row); it is corrected only in fix mode, which an admin requests.
//
// Every normal operation moves Redis and PostgreSQL in an order that can only leave Redis temporarily BELOW
// expected: a reservation decrements Redis before inserting its HELD row, and every release commits in
// PostgreSQL before incrementing Redis. Hence, in fix mode:
//
//   - Redis above expected is lowered at once. In-flight work can only hide part of the excess, never fake it,
//     so lowering never removes a unit that is really free.
//   - Redis below expected is raised only when the category is quiet: no reservation lock held for the event
//     and no reservation or order change in the last QuietWindow. Otherwise the deficit may just be work in
//     flight, and raising would hand out units twice; the fix is DEFERRED.
//
// A difference is only acted on when two samples in a row agree on it, and a correction is applied as a
// relative delta so a concurrent reservation is never overwritten. See ADR-002 "Kalau Redis mati".
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	reconciledb "github.com/rizzsv/warticket-flashsale/internal/reconcile/db"
	"github.com/rizzsv/warticket-flashsale/internal/reservation/stock"
)

// Mode selects what Reconcile may change.
type Mode int

const (
	// ModeReport restores a missing key and reports differences without changing them (the default).
	ModeReport Mode = iota
	// ModeFix also corrects a confirmed difference.
	ModeFix
)

// Source says who started a reconciliation; it is stored with every discrepancy.
type Source string

// Sources.
const (
	SourceStartup Source = "startup"
	SourceWorker  Source = "worker"
	SourceAdmin   Source = "admin"
)

// Action says what a reconciliation did.
type Action string

// Actions. WarmedUp, Reported, Fixed and Deferred are recorded in stock_discrepancies.
const (
	// ActionInSync: Redis equals expected.
	ActionInSync Action = "IN_SYNC"
	// ActionWarmedUp: the key was missing and was set to expected.
	ActionWarmedUp Action = "WARMED_UP"
	// ActionReported: a confirmed difference was logged and recorded, Redis unchanged.
	ActionReported Action = "REPORTED"
	// ActionFixed: a confirmed difference was corrected with a relative delta.
	ActionFixed Action = "FIXED"
	// ActionDeferred: fix mode found Redis below expected while the category was busy; nothing changed.
	ActionDeferred Action = "DEFERRED"
	// ActionTransient: the two samples disagreed (operations in flight); nothing done, the next run re-checks.
	ActionTransient Action = "TRANSIENT"
	// ActionSkipped: another reconciliation of this category holds the lock.
	ActionSkipped Action = "SKIPPED"
)

var (
	// ErrCategoryNotFound is returned for an unknown category.
	ErrCategoryNotFound = errors.New("ticket category not found")
	// ErrInProgress is returned when another reconciliation of the category is running.
	ErrInProgress = errors.New("reconciliation of this category is already running")
)

// Expected is the stock PostgreSQL accounts for, from one consistent snapshot.
type Expected struct {
	Quota          int32 `json:"quota"`
	Sold           int32 `json:"sold"`
	Held           int32 `json:"held"`
	PendingPayment int32 `json:"pending_payment"`
}

// Available is the value stock:{category_id} must hold. It is never negative: if PostgreSQL ever accounts for
// more than the quota (conflict C9), Redis must simply be empty.
func (e Expected) Available() int32 {
	return max(e.Quota-e.Sold-e.Held-e.PendingPayment, 0)
}

// Result describes one category's reconciliation.
type Result struct {
	CategoryID uuid.UUID `json:"category_id"`
	Action     Action    `json:"action"`
	Expected   int32     `json:"expected"`
	// Actual is the Redis value that was compared; nil when the key was missing.
	Actual *int32 `json:"actual"`
	// Difference is Actual − Expected (0 when the key was missing).
	Difference int32 `json:"difference"`
	// Applied is the value written to Redis by WARMED_UP or FIXED.
	Applied   *int32   `json:"applied,omitempty"`
	Breakdown Expected `json:"breakdown"`
}

// Discrepancy is one stock_discrepancies row.
type Discrepancy struct {
	CategoryID uuid.UUID
	Expected   Expected
	Actual     *int32
	Applied    *int32
	Action     Action
	Source     Source
}

// Repository is the PostgreSQL side of reconciliation.
type Repository interface {
	ComputeExpectedStock(ctx context.Context, categoryID uuid.UUID) (Expected, error)
	ListReconcilableCategoryIDs(ctx context.Context) ([]uuid.UUID, error)
	TryLockCategory(ctx context.Context, categoryID uuid.UUID) (bool, error)
	InsertDiscrepancy(ctx context.Context, d Discrepancy) error
	// CategoryActivity returns the category's event and whether any of its reservations or orders changed
	// within window.
	CategoryActivity(ctx context.Context, categoryID uuid.UUID, window time.Duration) (eventID uuid.UUID, active bool, err error)
	WithTx(tx pgx.Tx) Repository
}

// ReservationLocks reports reservations in flight (reservation.RedisLocker).
type ReservationLocks interface {
	ReservationsInFlight(ctx context.Context, eventID uuid.UUID) (bool, error)
}

// DefaultQuietWindow is how long a category must have been without reservation or order changes before fix
// mode may raise its counter. It covers the gap between a release's commit and its Redis step (bounded by
// 5 s timeouts) with a wide margin.
const DefaultQuietWindow = 30 * time.Second

// StockStore is the Redis side of reconciliation.
type StockStore interface {
	GetRemaining(ctx context.Context, categoryID uuid.UUID) (int32, bool, error)
	WarmUp(ctx context.Context, categoryID uuid.UUID, available int32) (bool, error)
	Adjust(ctx context.Context, categoryID uuid.UUID, delta, quota int32) (int32, error)
}

// The Redis store used in production must satisfy StockStore.
var _ StockStore = (*stock.RedisStore)(nil)

// Service reconciles Redis stock with PostgreSQL.
type Service struct {
	repo        Repository
	txPool      postgres.Beginner
	stock       StockStore
	locks       ReservationLocks
	quietWindow time.Duration
	log         *slog.Logger
}

// NewService returns a Service. Without locks, fix mode never raises a counter (it defers instead).
func NewService(repo Repository, txPool postgres.Beginner, stockStore StockStore, locks ReservationLocks, log *slog.Logger) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{repo: repo, txPool: txPool, stock: stockStore, locks: locks, quietWindow: DefaultQuietWindow, log: log}
}

// ComputeExpectedStock returns the stock PostgreSQL accounts for (W3-05 step 1).
func (s *Service) ComputeExpectedStock(ctx context.Context, categoryID uuid.UUID) (Expected, error) {
	return s.repo.ComputeExpectedStock(ctx, categoryID)
}

// ExpectedAvailable returns the value stock:{category_id} must hold. The reservation service uses it for its
// lazy warm-up (conflict C8).
func (s *Service) ExpectedAvailable(ctx context.Context, categoryID uuid.UUID) (int32, error) {
	exp, err := s.repo.ComputeExpectedStock(ctx, categoryID)
	if err != nil {
		return 0, err
	}
	return exp.Available(), nil
}

// Reconcile compares and, depending on mode, repairs one category (W3-05 steps 1–4). It holds a per-category
// advisory lock for the whole run, so concurrent runs (API instances, worker, admin) never stack corrections;
// when the lock is taken it returns ErrInProgress.
func (s *Service) Reconcile(ctx context.Context, categoryID uuid.UUID, mode Mode, source Source) (Result, error) {
	var res Result
	err := postgres.WithTx(ctx, s.txPool, func(tx pgx.Tx) error {
		repo := s.repo.WithTx(tx)
		locked, err := repo.TryLockCategory(ctx, categoryID)
		if err != nil {
			return err
		}
		if !locked {
			return ErrInProgress
		}
		res, err = s.reconcileLocked(ctx, repo, categoryID, mode, source)
		return err
	})
	if err != nil {
		return Result{}, err
	}
	return res, nil
}

type sample struct {
	exp    Expected
	actual int32
	exists bool
}

func (s *Service) sample(ctx context.Context, repo Repository, categoryID uuid.UUID) (sample, error) {
	// Redis first, then PostgreSQL: an operation in flight between the two reads can only make Redis look
	// lower than expected, never higher (see the package comment).
	actual, exists, err := s.stock.GetRemaining(ctx, categoryID)
	if err != nil {
		return sample{}, fmt.Errorf("read redis stock: %w", err)
	}
	exp, err := repo.ComputeExpectedStock(ctx, categoryID)
	if err != nil {
		return sample{}, err
	}
	return sample{exp: exp, actual: actual, exists: exists}, nil
}

func (s *Service) reconcileLocked(ctx context.Context, repo Repository, categoryID uuid.UUID, mode Mode, source Source) (Result, error) {
	first, err := s.sample(ctx, repo, categoryID)
	if err != nil {
		return Result{}, err
	}
	res := Result{CategoryID: categoryID, Expected: first.exp.Available(), Breakdown: first.exp}

	if !first.exists {
		// Step 3. Reserve and release are no-ops on a missing key, so nothing in flight can be lost here. If
		// another process (the reservation service's lazy warm-up) set it first, compare against its value.
		want := first.exp.Available()
		created, err := s.stock.WarmUp(ctx, categoryID, want)
		if err != nil {
			return Result{}, fmt.Errorf("warm up redis stock: %w", err)
		}
		if created {
			res.Action, res.Applied = ActionWarmedUp, &want
			s.log.Warn("redis stock key was missing; restored from postgres", slog.String("category_id", categoryID.String()),
				slog.Int("expected", int(want)), slog.String("source", string(source)))
			return res, s.record(ctx, repo, res, source)
		}
		if first, err = s.sample(ctx, repo, categoryID); err != nil {
			return Result{}, err
		}
		res.Expected, res.Breakdown = first.exp.Available(), first.exp
		if !first.exists { // deleted again right after another process set it: let the next run decide
			res.Action = ActionTransient
			return res, nil
		}
	}

	actual := first.actual
	res.Actual = &actual
	res.Difference = first.actual - first.exp.Available()
	if res.Difference == 0 {
		res.Action = ActionInSync
		return res, nil
	}

	// Step 4: confirm before acting. A reservation or release in flight shows up as a difference that changes
	// between samples; a real drift (lost compensation, manual edit) stays the same.
	second, err := s.sample(ctx, repo, categoryID)
	if err != nil {
		return Result{}, err
	}
	if !second.exists || second.actual-second.exp.Available() != res.Difference {
		res.Action = ActionTransient
		s.log.Debug("redis stock difference changed between samples; operations in flight, skipped",
			slog.String("category_id", categoryID.String()), slog.Int("difference", int(res.Difference)))
		return res, nil
	}
	actual = second.actual
	res.Actual, res.Expected, res.Breakdown = &actual, second.exp.Available(), second.exp

	if mode != ModeFix {
		res.Action = ActionReported
		s.log.Warn("redis stock differs from postgres", s.diffAttrs(res, source)...)
		return res, s.record(ctx, repo, res, source)
	}

	if res.Difference < 0 {
		// Raising: only safe when nothing is in flight. Checked after sampling, so anything that could have
		// affected the samples is either visible here (lock held, recent change) or fully done.
		quiet, err := s.quiet(ctx, repo, categoryID)
		if err != nil {
			return Result{}, err
		}
		if !quiet {
			res.Action = ActionDeferred
			s.log.Warn("redis stock is below postgres but the category is busy; fix deferred", s.diffAttrs(res, source)...)
			return res, s.record(ctx, repo, res, source)
		}
	}

	applied, err := s.stock.Adjust(ctx, categoryID, -res.Difference, second.exp.Quota)
	if err != nil {
		return Result{}, fmt.Errorf("correct redis stock: %w", err)
	}
	res.Action, res.Applied = ActionFixed, &applied
	s.log.Warn("redis stock corrected to match postgres", append(s.diffAttrs(res, source), slog.Int("applied", int(applied)))...)
	return res, s.record(ctx, repo, res, source)
}

func (s *Service) quiet(ctx context.Context, repo Repository, categoryID uuid.UUID) (bool, error) {
	if s.locks == nil {
		return false, nil
	}
	eventID, active, err := repo.CategoryActivity(ctx, categoryID, s.quietWindow)
	if err != nil || active {
		return false, err
	}
	inFlight, err := s.locks.ReservationsInFlight(ctx, eventID)
	if err != nil {
		return false, fmt.Errorf("check reservations in flight: %w", err)
	}
	return !inFlight, nil
}

func (s *Service) diffAttrs(res Result, source Source) []any {
	return []any{
		slog.String("category_id", res.CategoryID.String()), slog.Int("expected", int(res.Expected)),
		slog.Int("actual", int(*res.Actual)), slog.Int("difference", int(res.Difference)),
		slog.Int("quota", int(res.Breakdown.Quota)), slog.Int("sold", int(res.Breakdown.Sold)),
		slog.Int("held", int(res.Breakdown.Held)), slog.Int("pending_payment", int(res.Breakdown.PendingPayment)),
		slog.String("source", string(source)),
	}
}

func (s *Service) record(ctx context.Context, repo Repository, res Result, source Source) error {
	if err := repo.InsertDiscrepancy(ctx, Discrepancy{
		CategoryID: res.CategoryID, Expected: res.Breakdown, Actual: res.Actual, Applied: res.Applied,
		Action: res.Action, Source: source,
	}); err != nil {
		return fmt.Errorf("record stock discrepancy: %w", err)
	}
	return nil
}

// Summary counts the actions of one ReconcileAll run.
type Summary struct {
	Categories int
	Actions    map[Action]int
	Errors     int
}

// ReconcileAll reconciles every category that can still be reserved. A failing category is logged and counted;
// the others still run. The returned error joins every failure.
func (s *Service) ReconcileAll(ctx context.Context, mode Mode, source Source) (Summary, error) {
	ids, err := s.repo.ListReconcilableCategoryIDs(ctx)
	if err != nil {
		return Summary{}, err
	}
	sum := Summary{Categories: len(ids), Actions: map[Action]int{}}
	var errs []error
	for _, id := range ids {
		res, err := s.Reconcile(ctx, id, mode, source)
		switch {
		case errors.Is(err, ErrInProgress):
			sum.Actions[ActionSkipped]++
		case err != nil:
			sum.Errors++
			errs = append(errs, fmt.Errorf("category %s: %w", id, err))
			s.log.Error("stock reconciliation failed", slog.String("category_id", id.String()),
				slog.String("error", err.Error()), slog.String("source", string(source)))
		default:
			sum.Actions[res.Action]++
		}
	}
	return sum, errors.Join(errs...)
}

// Run reconciles all categories at once (startup) and then every interval until ctx ends (W3-05 step 5). The
// worker runs it in report mode.
func (s *Service) Run(ctx context.Context, interval time.Duration, mode Mode) {
	if interval <= 0 {
		interval = time.Minute
	}
	s.runOnce(ctx, mode)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.runOnce(ctx, mode)
		}
	}
}

func (s *Service) runOnce(ctx context.Context, mode Mode) {
	sum, err := s.ReconcileAll(ctx, mode, SourceWorker)
	if err != nil && ctx.Err() != nil {
		return // shutting down
	}
	if err != nil && sum.Categories == 0 {
		s.log.Error("stock reconciliation run failed", slog.String("error", err.Error()))
		return
	}
	s.log.Info("stock reconciliation run", slog.Int("categories", sum.Categories), slog.Int("errors", sum.Errors),
		slog.Int("in_sync", sum.Actions[ActionInSync]), slog.Int("warmed_up", sum.Actions[ActionWarmedUp]),
		slog.Int("reported", sum.Actions[ActionReported]), slog.Int("fixed", sum.Actions[ActionFixed]),
		slog.Int("transient", sum.Actions[ActionTransient]), slog.Int("skipped", sum.Actions[ActionSkipped]))
}

// PostgresRepository implements Repository.
type PostgresRepository struct {
	q *reconciledb.Queries
}

// NewPostgresRepository returns a PostgreSQL Repository.
func NewPostgresRepository(db reconciledb.DBTX) *PostgresRepository {
	return &PostgresRepository{q: reconciledb.New(db)}
}

// WithTx binds the repository to tx.
func (r *PostgresRepository) WithTx(tx pgx.Tx) Repository {
	return &PostgresRepository{q: r.q.WithTx(tx)}
}

// ComputeExpectedStock reads quota, sold, HELD and PENDING_PAYMENT in one statement.
func (r *PostgresRepository) ComputeExpectedStock(ctx context.Context, categoryID uuid.UUID) (Expected, error) {
	row, err := r.q.ComputeExpectedStock(ctx, categoryID)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Expected{}, ErrCategoryNotFound
		}
		return Expected{}, fmt.Errorf("compute expected stock: %w", err)
	}
	return Expected{Quota: row.Quota, Sold: row.Sold, Held: row.Held, PendingPayment: row.PendingPayment}, nil
}

// ListReconcilableCategoryIDs lists the categories of published events still on sale.
func (r *PostgresRepository) ListReconcilableCategoryIDs(ctx context.Context) ([]uuid.UUID, error) {
	ids, err := r.q.ListReconcilableCategoryIDs(ctx)
	if err != nil {
		return nil, fmt.Errorf("list categories to reconcile: %w", err)
	}
	return ids, nil
}

// TryLockCategory takes the category's reconciliation lock for the current transaction.
func (r *PostgresRepository) TryLockCategory(ctx context.Context, categoryID uuid.UUID) (bool, error) {
	locked, err := r.q.TryLockCategoryReconcile(ctx, categoryID.String())
	if err != nil {
		return false, fmt.Errorf("lock category for reconciliation: %w", err)
	}
	return locked, nil
}

// CategoryActivity reports the category's event and whether it changed within window (database clock).
func (r *PostgresRepository) CategoryActivity(ctx context.Context, categoryID uuid.UUID, window time.Duration) (uuid.UUID, bool, error) {
	row, err := r.q.CategoryActivity(ctx, reconciledb.CategoryActivityParams{
		WindowSeconds: window.Seconds(), CategoryID: categoryID,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return uuid.Nil, false, ErrCategoryNotFound
		}
		return uuid.Nil, false, fmt.Errorf("read category activity: %w", err)
	}
	return row.EventID, row.RecentlyActive, nil
}

// InsertDiscrepancy stores one stock_discrepancies row.
func (r *PostgresRepository) InsertDiscrepancy(ctx context.Context, d Discrepancy) error {
	if err := r.q.InsertStockDiscrepancy(ctx, reconciledb.InsertStockDiscrepancyParams{
		ID: uuid.New(), CategoryID: d.CategoryID, Expected: d.Expected.Available(),
		Actual: int4(d.Actual), Applied: int4(d.Applied),
		Quota: d.Expected.Quota, Sold: d.Expected.Sold, Held: d.Expected.Held, PendingPayment: d.Expected.PendingPayment,
		Action: string(d.Action), Source: string(d.Source),
	}); err != nil {
		return fmt.Errorf("insert stock discrepancy: %w", err)
	}
	return nil
}

func int4(v *int32) pgtype.Int4 {
	if v == nil {
		return pgtype.Int4{}
	}
	return pgtype.Int4{Int32: *v, Valid: true}
}
