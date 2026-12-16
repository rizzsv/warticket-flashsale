package paysim

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

func newTestDispatcher(t *testing.T, attempts int) *Dispatcher {
	t.Helper()
	signer, err := webhooksig.NewSigner(hmacFixture, 0)
	if err != nil {
		t.Fatal(err)
	}
	d, err := NewDispatcher(DispatcherConfig{Timeout: time.Second, MaxAttempts: attempts, BackoffBase: time.Millisecond}, signer, discardLogger())
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestNewDispatcherValidation(t *testing.T) {
	signer, err := webhooksig.NewSigner(hmacFixture, 0)
	if err != nil {
		t.Fatal(err)
	}
	for name, cfg := range map[string]DispatcherConfig{
		"zero timeout":  {Timeout: 0, MaxAttempts: 1, BackoffBase: time.Millisecond},
		"zero attempts": {Timeout: time.Second, MaxAttempts: 0, BackoffBase: time.Millisecond},
		"zero backoff":  {Timeout: time.Second, MaxAttempts: 1, BackoffBase: 0},
	} {
		if _, err := NewDispatcher(cfg, signer, discardLogger()); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
	if _, err := NewDispatcher(DispatcherConfig{Timeout: time.Second, MaxAttempts: 1, BackoffBase: time.Millisecond}, nil, discardLogger()); err == nil {
		t.Fatal("nil signer accepted")
	}
}

func TestShutdownCancelsPendingDeliveriesAtDeadline(t *testing.T) {
	rc := newReceiver(t)
	d := newTestDispatcher(t, 1)
	d.Schedule(rc.srv.URL, Event{EventID: uuid.NewString(), Status: EventPaid}, time.Hour)

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // deadline already reached: pending deliveries must be canceled, not awaited for an hour
	if err := d.Shutdown(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown = %v, want context.Canceled", err)
	}
	rc.expectNone(t)

	// After shutdown new webhooks are dropped instead of leaking goroutines.
	d.Schedule(rc.srv.URL, Event{EventID: uuid.NewString(), Status: EventPaid}, 0)
	if err := d.Shutdown(context.Background()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	rc.expectNone(t)
}

func TestShutdownWaitsForInFlightDelivery(t *testing.T) {
	rc := newReceiver(t)
	d := newTestDispatcher(t, 1)
	d.Schedule(rc.srv.URL, Event{EventID: uuid.NewString(), Status: EventPaid}, 20*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), waitLimit)
	defer cancel()
	if err := d.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	rc.next(t) // delivered before Shutdown returned
}

func TestUnreachableCallbackIsRetriedThenAbandoned(t *testing.T) {
	d := newTestDispatcher(t, 3)
	err := d.deliver(context.Background(), "http://127.0.0.1:1/hook", Event{EventID: "e"}, []byte(`{}`))
	if err == nil || !strings.Contains(err.Error(), "3 attempt(s) failed") {
		t.Fatalf("deliver = %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := d.deliver(ctx, "http://127.0.0.1:1/hook", Event{EventID: "e"}, []byte(`{}`)); err == nil {
		t.Fatal("canceled delivery must fail")
	}
}

func TestBackoffDoublesAndCaps(t *testing.T) {
	base := 100 * time.Millisecond
	for attempt, want := range map[int]time.Duration{1: 100 * time.Millisecond, 2: 200 * time.Millisecond, 3: 400 * time.Millisecond, 4: 800 * time.Millisecond, 20: maxBackoff} {
		if got := backoff(base, attempt); got != want {
			t.Fatalf("backoff(%d) = %v, want %v", attempt, got, want)
		}
	}
}

func TestRandomDelayStaysWithinDelayMax(t *testing.T) {
	s := NewServer(NewIntentStore(), nil, Chaos{DelayMax: 3 * time.Second}, &fixedRandom{vals: []float64{0, 0.5, 0.999999}}, discardLogger())
	for _, want := range []time.Duration{0, 1500 * time.Millisecond} {
		if got := s.randomDelay(); got != want {
			t.Fatalf("randomDelay = %v, want %v", got, want)
		}
	}
	if got := s.randomDelay(); got >= 3*time.Second {
		t.Fatalf("randomDelay = %v, must stay below DELAY_MAX", got)
	}
	none := NewServer(NewIntentStore(), nil, Chaos{}, &fixedRandom{vals: []float64{0.9}}, discardLogger())
	if got := none.randomDelay(); got != 0 {
		t.Fatalf("DELAY_MAX=0 must mean no delay, got %v", got)
	}
}

func TestCryptoRandomRange(t *testing.T) {
	r := cryptoRandom{}
	for range 1000 {
		if v := r.Float64(); v < 0 || v >= 1 {
			t.Fatalf("Float64 = %v outside [0,1)", v)
		}
	}
}

func TestConfigDefaultsAndValidation(t *testing.T) {
	t.Setenv("PAYMENT_WEBHOOK_SECRET", hmacFixture)
	c, err := LoadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if c.Port != 8090 || c.AutoPay || c.DuplicateRate != 0.1 || c.FailRate != 0 || c.DelayMax != 3*time.Second ||
		c.WebhookAttempts != 5 || c.WebhookTimeout != 5*time.Second {
		t.Fatalf("unexpected defaults %+v", c)
	}
	if ch := c.Chaos(); ch.DelayMax != 3*time.Second || ch.DuplicateRate != 0.1 {
		t.Fatalf("chaos %+v", ch)
	}
	if dc := c.DispatcherConfig(); dc.MaxAttempts != 5 || dc.BackoffBase != 500*time.Millisecond {
		t.Fatalf("dispatcher config %+v", dc)
	}

	invalid := map[string]func(*Config){
		"port":          func(c *Config) { c.Port = 0 },
		"short secret":  func(c *Config) { c.WebhookSecret = "short-but-secret-value" },
		"dup rate":      func(c *Config) { c.DuplicateRate = 1.5 },
		"fail rate":     func(c *Config) { c.FailRate = -0.1 },
		"delay":         func(c *Config) { c.DelayMax = -time.Second },
		"timeout":       func(c *Config) { c.WebhookTimeout = 0 },
		"attempts low":  func(c *Config) { c.WebhookAttempts = 0 },
		"attempts high": func(c *Config) { c.WebhookAttempts = 11 },
	}
	for name, mutate := range invalid {
		bad := c
		mutate(&bad)
		err := bad.Validate()
		if err == nil {
			t.Fatalf("%s accepted", name)
		}
		if strings.Contains(err.Error(), bad.WebhookSecret) {
			t.Fatalf("%s: error echoes the secret", name)
		}
	}

	t.Setenv("PAYMENT_WEBHOOK_SECRET", "")
	if _, err := LoadConfig(); err == nil {
		t.Fatal("missing secret accepted")
	}
}
