package waitingroom

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/catalog"
)

// CatalogReader is what the admission job reads from PostgreSQL: the sale window and the categories.
type CatalogReader interface {
	GetEventByID(ctx context.Context, id uuid.UUID) (catalog.Event, error)
	ListCategoriesByEventID(ctx context.Context, eventID uuid.UUID) ([]catalog.TicketCategory, error)
}

// StockReader reads a category's live Redis stock; ok is false when the key is not initialised.
type StockReader interface {
	GetRemaining(ctx context.Context, categoryID uuid.UUID) (remaining int32, ok bool, err error)
}

// Admitter is the admission job (W5-01 step 2). It runs in the worker; running several is safe because the
// rate is enforced inside Redis.
type Admitter struct {
	store   *Store
	catalog CatalogReader
	stock   StockReader
	cfg     Config
	nowFn   func() time.Time
	log     *slog.Logger
}

// NewAdmitter returns an Admitter.
func NewAdmitter(store *Store, cat CatalogReader, stock StockReader, cfg Config, log *slog.Logger) *Admitter {
	if log == nil {
		log = slog.Default()
	}
	return &Admitter{store: store, catalog: cat, stock: stock, cfg: cfg, nowFn: time.Now, log: log}
}

// Run admits users every cfg.Interval until ctx ends.
func (a *Admitter) Run(ctx context.Context) {
	a.log.Info("waiting room admission started", slog.Duration("interval", a.cfg.Interval),
		slog.Int("default_admit_rate", a.cfg.DefaultAdmitRate), slog.Duration("admission_ttl", a.cfg.AdmissionTTL))
	t := time.NewTicker(a.cfg.Interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			a.log.Info("waiting room admission stopped")
			return
		case <-t.C:
			if _, err := a.Tick(ctx); err != nil && ctx.Err() == nil {
				a.log.Error("waiting room admission failed", slog.String("error", err.Error()))
			}
		}
	}
}

// TickResult is what one admission run did, per event.
type TickResult struct {
	Admitted int64
	Waiting  int64
	SoldOut  int
}

// Tick runs one admission for every event with a queue: it refreshes the sold-out flag and, while the event is
// on sale and not sold out, admits the users the rate allows.
func (a *Admitter) Tick(ctx context.Context) (TickResult, error) {
	events, err := a.store.QueuedEvents(ctx)
	if err != nil {
		return TickResult{}, err
	}
	var res TickResult
	var errs []error
	for _, id := range events {
		admitted, waiting, soldOut, err := a.tickEvent(ctx, id)
		if err != nil {
			errs = append(errs, fmt.Errorf("event %s: %w", id, err))
			continue
		}
		res.Admitted += admitted
		res.Waiting += waiting
		if soldOut {
			res.SoldOut++
		}
		if admitted > 0 {
			a.log.Info("waiting room admitted users", slog.String("event_id", id.String()),
				slog.Int64("admitted", admitted), slog.Int64("waiting", waiting))
		}
	}
	return res, errors.Join(errs...)
}

func (a *Admitter) tickEvent(ctx context.Context, eventID uuid.UUID) (admitted, waiting int64, soldOut bool, err error) {
	ev, err := a.catalog.GetEventByID(ctx, eventID)
	if err != nil {
		return 0, 0, false, fmt.Errorf("lookup event: %w", err)
	}
	soldOut, err = a.soldOut(ctx, eventID)
	if err != nil {
		return 0, 0, false, err
	}
	if err := a.store.SetSoldOut(ctx, eventID, soldOut, a.flagTTL()); err != nil {
		return 0, 0, false, err
	}
	now := a.nowFn()
	onSale := ev.Status == "PUBLISHED" && !now.Before(ev.SaleStartsAt) && now.Before(ev.SaleEndsAt)
	if soldOut || !onSale {
		return 0, 0, soldOut, nil
	}
	admitted, waiting, err = a.store.Admit(ctx, eventID, a.cfg.DefaultAdmitRate, a.cfg.AdmissionTTL)
	return admitted, waiting, false, err
}

// soldOut is true when every category's live Redis stock is 0. A category whose key is not initialised yet
// counts as available: the first reservation warms it up from PostgreSQL.
func (a *Admitter) soldOut(ctx context.Context, eventID uuid.UUID) (bool, error) {
	cats, err := a.catalog.ListCategoriesByEventID(ctx, eventID)
	if err != nil {
		return false, fmt.Errorf("list categories: %w", err)
	}
	if len(cats) == 0 {
		return false, nil
	}
	for _, c := range cats {
		remaining, ok, err := a.stock.GetRemaining(ctx, c.ID)
		if err != nil {
			return false, err
		}
		if !ok || remaining > 0 {
			return false, nil
		}
	}
	return true, nil
}

// flagTTL outlives a few admission runs, so the flag disappears on its own if the worker stops.
func (a *Admitter) flagTTL() time.Duration {
	return max(3*a.cfg.Interval, 3*time.Second)
}
