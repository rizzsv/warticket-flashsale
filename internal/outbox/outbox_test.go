package outbox

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"

	outboxdb "github.com/rizzsv/warticket-flashsale/internal/outbox/db"
)

func TestAddRefusesAMissingTransaction(t *testing.T) {
	ev := Event{AggregateType: "order", AggregateID: uuid.New(), Type: "order.paid", Payload: map[string]int{"version": 1}}
	if err := Add(context.Background(), nil, ev); !errors.Is(err, ErrInvalidEvent) {
		t.Fatalf("err = %v, want ErrInvalidEvent", err)
	}
}

func TestValidate(t *testing.T) {
	valid := Event{AggregateType: "order", AggregateID: uuid.New(), Type: "order.paid", Payload: struct {
		Version int `json:"version"`
	}{1}}
	ev := valid
	payload, err := validate(&ev)
	if err != nil {
		t.Fatal(err)
	}
	if ev.ID == uuid.Nil || string(payload) != `{"version":1}` {
		t.Fatalf("id %s payload %s", ev.ID, payload)
	}
	fixed := valid
	fixed.ID = uuid.New()
	want := fixed.ID
	if _, err := validate(&fixed); err != nil || fixed.ID != want {
		t.Fatal("a given ID must be kept")
	}

	for name, mut := range map[string]func(*Event){
		"no aggregate type":   func(e *Event) { e.AggregateType = "" },
		"no aggregate id":     func(e *Event) { e.AggregateID = uuid.Nil },
		"no type":             func(e *Event) { e.Type = "" },
		"array payload":       func(e *Event) { e.Payload = []int{1} },
		"string payload":      func(e *Event) { e.Payload = "x" },
		"null payload":        func(e *Event) { e.Payload = nil },
		"unencodable payload": func(e *Event) { e.Payload = map[string]any{"f": func() {}} },
	} {
		ev := valid
		mut(&ev)
		if _, err := validate(&ev); !errors.Is(err, ErrInvalidEvent) {
			t.Errorf("%s: err = %v, want ErrInvalidEvent", name, err)
		}
	}
}

func TestRelayConfigDefaults(t *testing.T) {
	c := RelayConfig{}.withDefaults()
	if c.PollInterval != 500*time.Millisecond || c.BatchSize != 100 || c.PublishTimeout != 5*time.Second ||
		c.Retention != 7*24*time.Hour || c.CleanupInterval != time.Hour || c.StatsInterval != 30*time.Second {
		t.Fatalf("defaults %+v", c)
	}
	set := RelayConfig{PollInterval: time.Second, BatchSize: 7, PublishTimeout: time.Second, Retention: time.Hour,
		CleanupInterval: time.Minute, StatsInterval: time.Minute}
	if got := set.withDefaults(); got != set {
		t.Fatalf("explicit values replaced: %+v", got)
	}
}

func TestTruncateErrorKeepsValidUTF8(t *testing.T) {
	if got := truncateError(errors.New("short")); got != "short" {
		t.Fatal(got)
	}
	long := strings.Repeat("é", maxLastErrorLen) // 2 bytes each: a cut can land inside a rune
	got := truncateError(errors.New(long))
	if len(got) > maxLastErrorLen || !utf8.ValidString(got) || len(got) < maxLastErrorLen-1 {
		t.Fatalf("len %d valid %v", len(got), utf8.ValidString(got))
	}
}

func TestEnvelopeOfUsesTheRowIDAsMessageID(t *testing.T) {
	row := outboxdb.ClaimUnpublishedEventsRow{ID: uuid.New(), EventType: "order.paid", Payload: []byte(`{"version":1}`),
		CreatedAt: time.Date(2026, 12, 16, 10, 0, 0, 0, time.FixedZone("WIB", 7*3600))}
	env := envelopeOf(row)
	if env.ID != row.ID.String() || env.Type != "order.paid" || string(env.Payload) != `{"version":1}` ||
		env.OccurredAt.Location() != time.UTC || !env.OccurredAt.Equal(row.CreatedAt) {
		t.Fatalf("envelope %+v", env)
	}
}
