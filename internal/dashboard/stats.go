// Package dashboard serves the admin view of a running sale (W5-03, RIZ-36): stock per category in PostgreSQL
// and Redis, the waiting room, held reservations, orders per status, dead-letter queues and the latest stock
// discrepancy, as JSON (GET /v1/admin/events/{id}/stats) and as a page (/admin) that polls it.
//
// The stats are computed at most once per second per event: the JSON is cached in Redis for CacheTTL, so any
// number of admins polling during a load test costs one computation a second.
package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	goredis "github.com/redis/go-redis/v9"

	dashboarddb "github.com/rizzsv/warticket-flashsale/internal/dashboard/db"
	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/waitingroom"
)

// CacheTTL is how long computed stats are served from Redis (RIZ-36 step 4: "cache 1 detik").
const CacheTTL = time.Second

// brokerTimeout bounds the dead-letter depth lookup, so a broker that is down does not hold the page.
const brokerTimeout = time.Second

// Order statuses, always present in Stats.Orders.
var orderStatuses = []string{"PENDING_PAYMENT", "PAID", "FAILED", "EXPIRED", "PAID_AFTER_EXPIRY"}

// ErrEventNotFound means the event does not exist.
var ErrEventNotFound = errors.New("event not found")

// StockReader reads a category's Redis stock counter; *stock.RedisStore implements it.
type StockReader interface {
	GetRemaining(ctx context.Context, categoryID uuid.UUID) (int32, bool, error)
}

// QueueReader reads an event's waiting room; *waitingroom.Service implements it.
type QueueReader interface {
	Info(ctx context.Context, eventID uuid.UUID) (waitingroom.QueueInfo, error)
}

// DepthReader counts the messages of queues; *mq.Client implements it.
type DepthReader interface {
	QueueDepths(ctx context.Context, queues ...string) (map[string]int, error)
}

// Stats is the dashboard's view of one event.
type Stats struct {
	GeneratedAt       time.Time        `json:"generated_at"`
	Event             Event            `json:"event"`
	Totals            Totals           `json:"totals"`
	Categories        []Category       `json:"categories"`
	Queue             *Queue           `json:"queue"`
	Orders            map[string]int64 `json:"orders"`
	DLQ               DLQ              `json:"dlq"`
	LatestDiscrepancy *Discrepancy     `json:"latest_discrepancy"`
	// Warnings name the parts that could not be read; those parts are null or marked unavailable.
	Warnings []string `json:"warnings,omitempty"`
}

// Event identifies the event and its sale window.
type Event struct {
	ID           uuid.UUID `json:"id"`
	Name         string    `json:"name"`
	Status       string    `json:"status"`
	SaleStartsAt time.Time `json:"sale_starts_at"`
	SaleEndsAt   time.Time `json:"sale_ends_at"`
}

// Totals add up the categories. RedisStock is null when no category's Redis counter could be read.
type Totals struct {
	Quota      int64  `json:"quota"`
	Sold       int64  `json:"sold"`
	HeldQty    int64  `json:"held_qty"`
	RedisStock *int64 `json:"redis_stock"`
}

// Category is one ticket category. Sold is ticket_categories.sold (the source of truth); SummaryTicketsSold is
// the sales_summary read model, which follows order.paid messages and may lag behind.
type Category struct {
	ID                 uuid.UUID `json:"id"`
	Name               string    `json:"name"`
	Quota              int32     `json:"quota"`
	Sold               int32     `json:"sold"`
	HeldReservations   int64     `json:"held_reservations"`
	HeldQty            int64     `json:"held_qty"`
	RedisStock         *int32    `json:"redis_stock"`
	SummaryTicketsSold int64     `json:"summary_tickets_sold"`
	SummaryRevenueIDR  int64     `json:"summary_revenue_idr"`
}

// Queue is the event's waiting room (W5-01): Waiting is ZCARD queue:{event}.
type Queue struct {
	Waiting        int64 `json:"waiting"`
	Admitted       int64 `json:"admitted"`
	AdmitRate      int   `json:"admit_rate"`
	RateOverridden bool  `json:"rate_overridden"`
	SoldOut        bool  `json:"sold_out"`
}

// DLQ counts the messages in every dead-letter queue. Available is false when the broker could not be asked.
type DLQ struct {
	Available bool           `json:"available"`
	Total     int            `json:"total"`
	Queues    map[string]int `json:"queues"`
}

// Discrepancy is the most recent row of stock_discrepancies for the event's categories (W3-05).
type Discrepancy struct {
	CategoryID uuid.UUID `json:"category_id"`
	Expected   int32     `json:"expected"`
	Actual     *int32    `json:"actual"`
	Applied    *int32    `json:"applied"`
	Action     string    `json:"action"`
	Source     string    `json:"source"`
	DetectedAt time.Time `json:"detected_at"`
}

// Service computes and caches Stats.
type Service struct {
	q      *dashboarddb.Queries
	stock  StockReader
	queue  QueueReader
	broker DepthReader // nil when the process has no broker client
	cache  *goredis.Client
	log    *slog.Logger
	now    func() time.Time
}

// NewService returns a Service. broker may be nil.
func NewService(dbtx dashboarddb.DBTX, stock StockReader, queue QueueReader, broker DepthReader, cache *goredis.Client,
	log *slog.Logger,
) *Service {
	if log == nil {
		log = slog.Default()
	}
	return &Service{q: dashboarddb.New(dbtx), stock: stock, queue: queue, broker: broker, cache: cache, log: log,
		now: time.Now}
}

func cacheKey(eventID uuid.UUID) string { return "admin:stats:" + eventID.String() }

// StatsJSON returns the event's stats as JSON, and whether they came from the cache.
func (s *Service) StatsJSON(ctx context.Context, eventID uuid.UUID) ([]byte, bool, error) {
	if s.cache != nil {
		raw, err := s.cache.Get(ctx, cacheKey(eventID)).Bytes()
		switch {
		case err == nil:
			return raw, true, nil
		case !errors.Is(err, goredis.Nil):
			s.log.Warn("dashboard stats cache read failed", slog.String("event_id", eventID.String()),
				slog.String("error", err.Error()))
		}
	}
	st, err := s.Compute(ctx, eventID)
	if err != nil {
		return nil, false, err
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return nil, false, fmt.Errorf("encode stats: %w", err)
	}
	if s.cache != nil {
		if err := s.cache.Set(ctx, cacheKey(eventID), raw, CacheTTL).Err(); err != nil {
			s.log.Warn("dashboard stats cache write failed", slog.String("event_id", eventID.String()),
				slog.String("error", err.Error()))
		}
	}
	return raw, false, nil
}

// Compute reads the stats without the cache. PostgreSQL failures are errors; Redis and RabbitMQ failures are
// reported in Warnings and leave their parts empty, so the page keeps working while a dependency is down.
func (s *Service) Compute(ctx context.Context, eventID uuid.UUID) (Stats, error) {
	ev, err := s.q.GetEvent(ctx, eventID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Stats{}, ErrEventNotFound
	}
	if err != nil {
		return Stats{}, fmt.Errorf("load event: %w", err)
	}
	cats, err := s.q.ListCategoryStats(ctx, eventID)
	if err != nil {
		return Stats{}, fmt.Errorf("list categories: %w", err)
	}
	ids := make([]uuid.UUID, len(cats))
	for i, c := range cats {
		ids[i] = c.ID
	}

	st := Stats{
		Event: Event{ID: ev.ID, Name: ev.Name, Status: ev.Status, SaleStartsAt: ev.SaleStartsAt.UTC(),
			SaleEndsAt: ev.SaleEndsAt.UTC()},
		Categories: make([]Category, len(cats)),
		Orders:     make(map[string]int64, len(orderStatuses)),
		DLQ:        DLQ{Queues: map[string]int{}},
	}
	for _, status := range orderStatuses {
		st.Orders[status] = 0
	}

	var (
		wg                        sync.WaitGroup
		mu                        sync.Mutex
		ordersErr, discrepancyErr error
		orders                    []dashboarddb.CountOrdersByStatusRow
		discrepancies             []dashboarddb.LatestDiscrepancyRow
		stocks                    = make([]*int32, len(cats))
		queue                     *Queue
		depths                    map[string]int
		warn                      = func(msg string) { mu.Lock(); st.Warnings = append(st.Warnings, msg); mu.Unlock() }
	)
	wg.Go(func() { orders, ordersErr = s.q.CountOrdersByStatus(ctx, ids) })
	wg.Go(func() { discrepancies, discrepancyErr = s.q.LatestDiscrepancy(ctx, ids) })
	wg.Go(func() {
		for i, id := range ids {
			n, ok, err := s.stock.GetRemaining(ctx, id)
			switch {
			case err != nil:
				warn("redis stock unavailable")
				return
			case !ok:
				warn("redis stock missing for category " + id.String())
			default:
				stocks[i] = &n
			}
		}
	})
	wg.Go(func() {
		info, err := s.queue.Info(ctx, eventID)
		if err != nil {
			warn("waiting room unavailable")
			return
		}
		queue = &Queue{Waiting: info.Waiting, Admitted: info.Admitted, AdmitRate: info.AdmitRate,
			RateOverridden: info.RateOverridden, SoldOut: info.SoldOut}
	})
	wg.Go(func() {
		if s.broker == nil {
			warn("message broker not configured")
			return
		}
		bctx, cancel := context.WithTimeout(ctx, brokerTimeout)
		defer cancel()
		queues := messaging.ConsumerQueues()
		dlqs := make([]string, len(queues))
		for i, q := range queues {
			dlqs[i] = messaging.DeadLetterQueue(q)
		}
		d, err := s.broker.QueueDepths(bctx, dlqs...)
		if err != nil {
			warn("dead-letter queues unavailable")
			return
		}
		depths = d
	})
	wg.Wait()
	if ordersErr != nil {
		return Stats{}, fmt.Errorf("count orders: %w", ordersErr)
	}
	if discrepancyErr != nil {
		return Stats{}, fmt.Errorf("latest discrepancy: %w", discrepancyErr)
	}

	for i, c := range cats {
		st.Categories[i] = Category{ID: c.ID, Name: c.Name, Quota: c.Quota, Sold: c.Sold, HeldReservations: c.HeldReservations,
			HeldQty: c.HeldQty, RedisStock: stocks[i], SummaryTicketsSold: c.SummaryTicketsSold,
			SummaryRevenueIDR: c.SummaryRevenueIdr}
		st.Totals.Quota += int64(c.Quota)
		st.Totals.Sold += int64(c.Sold)
		st.Totals.HeldQty += c.HeldQty
		if stocks[i] != nil {
			if st.Totals.RedisStock == nil {
				st.Totals.RedisStock = new(int64)
			}
			*st.Totals.RedisStock += int64(*stocks[i])
		}
	}
	for _, o := range orders {
		st.Orders[o.Status] = o.Orders
	}
	if len(discrepancies) > 0 {
		d := discrepancies[0]
		st.LatestDiscrepancy = &Discrepancy{CategoryID: d.CategoryID, Expected: d.Expected, Action: d.Action,
			Source: d.Source, DetectedAt: d.DetectedAt.UTC()}
		if d.Actual.Valid {
			st.LatestDiscrepancy.Actual = &d.Actual.Int32
		}
		if d.Applied.Valid {
			st.LatestDiscrepancy.Applied = &d.Applied.Int32
		}
	}
	st.Queue = queue
	if depths != nil {
		st.DLQ.Available = true
		for q, n := range depths {
			st.DLQ.Queues[q] = n
			st.DLQ.Total += n
		}
	}
	sort.Strings(st.Warnings)
	st.GeneratedAt = s.now().UTC()
	return st, nil
}
