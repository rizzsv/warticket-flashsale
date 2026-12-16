package outbox

import (
	"context"
	"errors"
	"testing"

	"github.com/google/uuid"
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
