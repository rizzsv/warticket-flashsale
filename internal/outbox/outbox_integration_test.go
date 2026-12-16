//go:build integration

package outbox_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	"github.com/rizzsv/warticket-flashsale/internal/outbox"
	"github.com/rizzsv/warticket-flashsale/internal/platform/postgres"
	"github.com/rizzsv/warticket-flashsale/internal/testutil"
)

var (
	pg     *testutil.PostgresEnv
	broker *testutil.RabbitMQEnv
)

func TestMain(m *testing.M) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	env, err := testutil.StartPostgres(ctx)
	if err == nil {
		pg = env
		broker, err = testutil.StartRabbitMQ(ctx)
	}
	cancel()
	code := 1
	if err != nil {
		fmt.Fprintf(os.Stderr, "start containers: %v\n", err)
	} else {
		code = m.Run()
	}
	closeCtx, closeCancel := context.WithTimeout(context.Background(), 30*time.Second)
	if err := broker.Close(closeCtx); err != nil {
		fmt.Fprintf(os.Stderr, "close rabbitmq: %v\n", err)
	}
	if pg != nil {
		if err := pg.Close(closeCtx); err != nil {
			fmt.Fprintf(os.Stderr, "close postgres: %v\n", err)
		}
	}
	closeCancel()
	os.Exit(code)
}

func count(t *testing.T, id uuid.UUID) int {
	t.Helper()
	var n int
	if err := pg.Pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox_events WHERE id = $1`, id).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func event(aggregateType string) outbox.Event {
	return outbox.Event{ID: uuid.New(), AggregateType: aggregateType, AggregateID: uuid.New(), Type: "thing.happened",
		Payload: map[string]any{"version": 1, "n": 7}}
}

// AC3 (W4-02): Add only accepts a transaction. A pool or a plain connection is not a pgx.Tx, so passing one does
// not compile; this test documents that with the real types.
func TestIntegrationAddAcceptsOnlyATransaction(t *testing.T) {
	var pool any = pg.Pool
	if _, ok := pool.(pgx.Tx); ok {
		t.Fatal("*pgxpool.Pool must not satisfy pgx.Tx")
	}
	conn, err := pg.Pool.Acquire(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var c any = conn
	if _, ok := c.(pgx.Tx); ok {
		t.Fatal("*pgxpool.Conn must not satisfy pgx.Tx")
	}
}

func TestIntegrationAddCommitsAndRollsBackWithTheTransaction(t *testing.T) {
	ctx := context.Background()
	committed := event("order")
	if err := postgres.WithTx(ctx, pg.Pool, func(tx pgx.Tx) error { return outbox.Add(ctx, tx, committed) }); err != nil {
		t.Fatal(err)
	}
	if count(t, committed.ID) != 1 {
		t.Fatal("committed event missing")
	}
	var aggType, evType, payload string
	var published bool
	if err := pg.Pool.QueryRow(ctx, `SELECT aggregate_type, event_type, payload::text, published_at IS NOT NULL
		FROM outbox_events WHERE id = $1`, committed.ID).Scan(&aggType, &evType, &payload, &published); err != nil {
		t.Fatal(err)
	}
	if aggType != "order" || evType != "thing.happened" || payload != `{"n": 7, "version": 1}` || published {
		t.Fatalf("stored %s %s %s published=%v", aggType, evType, payload, published)
	}

	rolledBack := event("order")
	errAfter := errors.New("fail after add")
	if err := postgres.WithTx(ctx, pg.Pool, func(tx pgx.Tx) error {
		if err := outbox.Add(ctx, tx, rolledBack); err != nil {
			return err
		}
		return errAfter
	}); !errors.Is(err, errAfter) {
		t.Fatal(err)
	}
	if count(t, rolledBack.ID) != 0 {
		t.Fatal("rolled-back event persisted")
	}
}

func TestIntegrationDuplicateRules(t *testing.T) {
	ctx := context.Background()
	add := func(ev outbox.Event) error {
		return postgres.WithTx(ctx, pg.Pool, func(tx pgx.Tx) error { return outbox.Add(ctx, tx, ev) })
	}
	first := event("order")
	if err := add(first); err != nil {
		t.Fatal(err)
	}
	sameID := event("order")
	sameID.ID = first.ID
	if err := add(sameID); !errors.Is(err, outbox.ErrDuplicateEvent) {
		t.Fatalf("same id: %v", err)
	}
	sameOrderEvent := first
	sameOrderEvent.ID = uuid.New()
	if err := add(sameOrderEvent); !errors.Is(err, outbox.ErrDuplicateEvent) {
		t.Fatalf("same order event type: %v", err)
	}
	otherType := first
	otherType.ID, otherType.Type = uuid.New(), "thing.undone"
	if err := add(otherType); err != nil {
		t.Fatalf("another event type for the same order: %v", err)
	}
	// The one-per-order rule is scoped to order aggregates.
	other := event("ticket")
	again := other
	again.ID = uuid.New()
	if err := add(other); err != nil {
		t.Fatal(err)
	}
	if err := add(again); err != nil {
		t.Fatalf("non-order aggregate with a repeated type: %v", err)
	}
}

func TestIntegrationDatabaseRejectsNonObjectPayload(t *testing.T) {
	_, err := pg.Pool.Exec(context.Background(), `INSERT INTO outbox_events (id, aggregate_type, aggregate_id, event_type, payload)
		VALUES ($1, 'order', $2, 'x', '[1]')`, uuid.New(), uuid.New())
	if !postgres.IsCheckViolation(err) {
		t.Fatalf("array payload: %v, want chk_outbox_events_payload_object", err)
	}
}
