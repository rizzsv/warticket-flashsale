package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	outboxdb "github.com/rizzsv/warticket-flashsale/internal/outbox/db"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
)

// Relay defaults (W4-03).
const (
	DefaultPollInterval    = 500 * time.Millisecond
	DefaultBatchSize       = int32(100)
	DefaultPublishTimeout  = 5 * time.Second
	DefaultRetention       = 7 * 24 * time.Hour
	DefaultCleanupInterval = time.Hour
	DefaultStatsInterval   = 30 * time.Second

	// maxLastErrorLen bounds outbox_events.last_error.
	maxLastErrorLen = 500
	// cleanupBatch is how many published rows one DELETE removes.
	cleanupBatch = int32(1000)
	// staleBacklogAge is when an unpublished row turns the backlog log line into a warning.
	staleBacklogAge = time.Minute
	// dbStatementTimeout bounds every statement of the relay transaction (and its begin, commit and rollback).
	// Those statements do not follow shutdown, so this is what stops a stuck lock or connection from hanging
	// the relay and with it the worker's shutdown.
	dbStatementTimeout = 10 * time.Second
)

// Publisher publishes one envelope and returns only after the broker confirmed it. *mq.Client implements it.
type Publisher interface {
	Publish(ctx context.Context, routingKey string, env mq.Envelope) error
	Connected() bool
}

// DB is what the relay needs from PostgreSQL; *pgxpool.Pool implements it.
type DB interface {
	postgres.Beginner
	outboxdb.DBTX
}

// RelayConfig configures a Relay. Zero values mean the defaults above.
type RelayConfig struct {
	PollInterval    time.Duration
	BatchSize       int32
	PublishTimeout  time.Duration
	Retention       time.Duration
	CleanupInterval time.Duration
	StatsInterval   time.Duration
}

func (c RelayConfig) withDefaults() RelayConfig {
	if c.PollInterval <= 0 {
		c.PollInterval = DefaultPollInterval
	}
	if c.BatchSize < 1 {
		c.BatchSize = DefaultBatchSize
	}
	if c.PublishTimeout <= 0 {
		c.PublishTimeout = DefaultPublishTimeout
	}
	if c.Retention <= 0 {
		c.Retention = DefaultRetention
	}
	if c.CleanupInterval <= 0 {
		c.CleanupInterval = DefaultCleanupInterval
	}
	if c.StatsInterval <= 0 {
		c.StatsInterval = DefaultStatsInterval
	}
	return c
}

// RelayResult summarises one RelayOnce call.
type RelayResult struct {
	Claimed   int
	Published int
	Failed    int
}

// Backlog is the unpublished part of the outbox.
type Backlog struct {
	Pending   int64
	OldestAge time.Duration
}

// Relay publishes committed outbox rows to RabbitMQ (polling publisher). Several relays may run at once: each
// claims its rows with FOR UPDATE SKIP LOCKED, so no row is published by two relays. Delivery is still
// at-least-once: if the process dies after the broker confirmed a message and before the transaction that sets
// published_at commits, that row is published again by the next poll. Consumers deduplicate by message ID.
type Relay struct {
	db  DB
	pub Publisher
	cfg RelayConfig
	log *slog.Logger

	published atomic.Int64
}

// NewRelay returns a Relay.
func NewRelay(db DB, pub Publisher, cfg RelayConfig, log *slog.Logger) *Relay {
	if log == nil {
		log = slog.Default()
	}
	return &Relay{db: db, pub: pub, cfg: cfg.withDefaults(), log: log}
}

// Published returns how many rows this relay has marked published since it started.
func (r *Relay) Published() int64 { return r.published.Load() }

// Run relays until ctx ends: every PollInterval, or immediately again after a full batch. It also deletes rows
// published more than Retention ago every CleanupInterval and logs the backlog every StatsInterval.
func (r *Relay) Run(ctx context.Context) {
	r.log.Info("outbox relay started", slog.Duration("poll_interval", r.cfg.PollInterval),
		slog.Int("batch_size", int(r.cfg.BatchSize)), slog.Duration("retention", r.cfg.Retention))
	poll := time.NewTimer(0)
	defer poll.Stop()
	cleanup := time.NewTicker(r.cfg.CleanupInterval)
	defer cleanup.Stop()
	stats := time.NewTicker(r.cfg.StatsInterval)
	defer stats.Stop()
	r.cleanup(ctx)

	var lastPublished int64
	for {
		select {
		case <-ctx.Done():
			r.log.Info("outbox relay stopped gracefully", slog.Int64("published", r.Published()))
			return
		case <-cleanup.C:
			r.cleanup(ctx)
		case <-stats.C:
			total := r.Published()
			r.logBacklog(ctx, total-lastPublished)
			lastPublished = total
		case <-poll.C:
			res, err := r.RelayOnce(ctx)
			next := r.cfg.PollInterval
			switch {
			case err != nil:
				if ctx.Err() == nil {
					r.log.Error("outbox relay batch failed", slog.String("error", err.Error()))
				}
			case res.Failed == 0 && res.Claimed == int(r.cfg.BatchSize):
				next = 0 // a full batch: more rows are probably waiting
			}
			poll.Reset(next)
		}
	}
}

// RelayOnce claims up to BatchSize unpublished rows, publishes them in order and marks the confirmed ones
// published, all in one transaction. The first failed publish stops the batch: its row records the attempt and
// the error, and it and the rest stay pending for the next poll. While the broker is disconnected nothing is
// claimed, so no row lock is held while waiting for it.
//
// Publishing follows ctx (shutdown stops it), but the database statements do not: rows the broker already
// confirmed are marked published even when ctx ends mid-batch. Each statement has its own dbStatementTimeout.
func (r *Relay) RelayOnce(ctx context.Context) (res RelayResult, err error) {
	if !r.pub.Connected() {
		return RelayResult{}, nil
	}
	base := context.WithoutCancel(ctx)

	bctx, cancel := context.WithTimeout(base, dbStatementTimeout)
	tx, err := r.db.BeginTx(bctx, pgx.TxOptions{})
	cancel()
	if err != nil {
		return RelayResult{}, fmt.Errorf("begin relay tx: %w", err)
	}
	committed := false
	defer func(base context.Context) {
		if committed {
			return
		}
		rctx, cancel := context.WithTimeout(base, dbStatementTimeout)
		defer cancel()
		if rbErr := tx.Rollback(rctx); rbErr != nil && !errors.Is(rbErr, pgx.ErrTxClosed) {
			err = errors.Join(err, fmt.Errorf("rollback relay tx: %w", rbErr))
		}
	}(base)

	q := outboxdb.New(tx)
	cctx, cancel := context.WithTimeout(base, dbStatementTimeout)
	rows, err := q.ClaimUnpublishedEvents(cctx, r.cfg.BatchSize)
	cancel()
	if err != nil {
		return RelayResult{}, fmt.Errorf("claim outbox rows: %w", err)
	}
	res.Claimed = len(rows)
	sent := make([]uuid.UUID, 0, len(rows))
	for _, row := range rows {
		pubErr := r.publish(ctx, row)
		if pubErr == nil {
			sent = append(sent, row.ID)
			continue
		}
		if ctx.Err() != nil {
			break // shutting down: not the row's fault
		}
		res.Failed++
		fctx, cancel := context.WithTimeout(base, dbStatementTimeout)
		err := q.RecordPublishFailure(fctx, outboxdb.RecordPublishFailureParams{
			ID: row.ID, LastError: pgtype.Text{String: truncateError(pubErr), Valid: true},
		})
		cancel()
		if err != nil {
			return RelayResult{}, fmt.Errorf("record publish failure: %w", err)
		}
		r.log.Warn("outbox publish failed; will retry", slog.String("event_id", row.ID.String()),
			slog.String("event_type", row.EventType), slog.Int("attempts", int(row.Attempts)+1),
			slog.String("error", pubErr.Error()))
		break
	}
	if len(sent) > 0 {
		mctx, cancel := context.WithTimeout(base, dbStatementTimeout)
		n, err := q.MarkEventsPublished(mctx, sent)
		cancel()
		if err != nil {
			return RelayResult{}, fmt.Errorf("mark outbox rows published: %w", err)
		}
		res.Published = int(n)
	}

	cmctx, cancel := context.WithTimeout(base, dbStatementTimeout)
	err = tx.Commit(cmctx)
	cancel()
	if err != nil {
		return RelayResult{}, fmt.Errorf("commit relay tx: %w", err)
	}
	committed = true
	r.published.Add(int64(res.Published))
	return res, nil
}

func (r *Relay) publish(ctx context.Context, row outboxdb.ClaimUnpublishedEventsRow) error {
	ctx, cancel := context.WithTimeout(ctx, r.cfg.PublishTimeout)
	defer cancel()
	return r.pub.Publish(ctx, row.EventType, envelopeOf(row))
}

// envelopeOf is the message for an outbox row: its ID is the message ID consumers deduplicate on.
func envelopeOf(row outboxdb.ClaimUnpublishedEventsRow) mq.Envelope {
	return mq.Envelope{
		ID: row.ID.String(), Type: row.EventType, OccurredAt: row.CreatedAt.UTC(), Payload: json.RawMessage(row.Payload),
	}
}

// Backlog reports how many rows wait to be published and the age of the oldest.
func (r *Relay) Backlog(ctx context.Context) (Backlog, error) {
	row, err := outboxdb.New(r.db).OutboxBacklog(ctx)
	if err != nil {
		return Backlog{}, fmt.Errorf("outbox backlog: %w", err)
	}
	return Backlog{Pending: row.Pending, OldestAge: time.Duration(row.OldestAgeSeconds * float64(time.Second))}, nil
}

// logBacklog is the relay's pending-count metric (structured log until W7 adds Prometheus).
func (r *Relay) logBacklog(ctx context.Context, publishedSinceLast int64) {
	b, err := r.Backlog(ctx)
	if err != nil {
		if ctx.Err() == nil {
			r.log.Error("outbox backlog query failed", slog.String("error", err.Error()))
		}
		return
	}
	if b.Pending == 0 && publishedSinceLast == 0 {
		return
	}
	attrs := []any{slog.Int64("pending", b.Pending), slog.Duration("oldest_age", b.OldestAge.Round(time.Millisecond)),
		slog.Int64("published", publishedSinceLast), slog.Bool("broker_connected", r.pub.Connected())}
	if b.OldestAge > staleBacklogAge {
		r.log.Warn("outbox backlog is not draining", attrs...)
		return
	}
	r.log.Info("outbox backlog", attrs...)
}

// Cleanup deletes rows published before now - Retention, in batches, and returns how many it deleted.
func (r *Relay) Cleanup(ctx context.Context) (int64, error) {
	cutoff := time.Now().Add(-r.cfg.Retention)
	q := outboxdb.New(r.db)
	var total int64
	for {
		n, err := q.DeletePublishedBefore(ctx, outboxdb.DeletePublishedBeforeParams{
			PublishedBefore: cutoff, BatchLimit: cleanupBatch,
		})
		if err != nil {
			return total, fmt.Errorf("delete published outbox rows: %w", err)
		}
		total += n
		if n < int64(cleanupBatch) {
			return total, nil
		}
	}
}

func (r *Relay) cleanup(ctx context.Context) {
	n, err := r.Cleanup(ctx)
	switch {
	case err != nil && !errors.Is(err, context.Canceled):
		r.log.Error("outbox cleanup failed", slog.String("error", err.Error()))
	case n > 0:
		r.log.Info("outbox cleanup deleted published rows", slog.Int64("deleted", n), slog.Duration("retention", r.cfg.Retention))
	}
}

// truncateError keeps last_error short and valid UTF-8.
func truncateError(err error) string {
	s := err.Error()
	if len(s) <= maxLastErrorLen {
		return s
	}
	s = s[:maxLastErrorLen]
	for !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
