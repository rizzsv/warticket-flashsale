package mq

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func TestNewAppliesDefaultsAndRequiresURL(t *testing.T) {
	if _, err := New(Config{}, Topology{}, discard()); err == nil {
		t.Fatal("missing URL accepted")
	}
	c, err := New(Config{URL: "amqp://x"}, Topology{}, discard())
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.Prefetch != DefaultPrefetch || c.cfg.MinBackoff != DefaultMinBackoff || c.cfg.MaxBackoff != DefaultMaxBackoff {
		t.Fatalf("defaults not applied: %+v", c.cfg)
	}
	c, err = New(Config{URL: "amqp://x", MinBackoff: time.Minute, MaxBackoff: time.Second}, Topology{}, discard())
	if err != nil {
		t.Fatal(err)
	}
	if c.cfg.MaxBackoff < c.cfg.MinBackoff {
		t.Fatalf("max backoff %s below min %s", c.cfg.MaxBackoff, c.cfg.MinBackoff)
	}
}

func TestJitterStaysWithinHalfAndFull(t *testing.T) {
	for _, d := range []time.Duration{time.Millisecond, 250 * time.Millisecond, 10 * time.Second} {
		for range 1000 {
			if j := jitter(d); j < d/2 || j > d {
				t.Fatalf("jitter(%s) = %s, want within [%s, %s]", d, j, d/2, d)
			}
		}
	}
	if jitter(0) != 0 {
		t.Fatal("jitter(0) must be 0")
	}
}

func TestRedactNeverLeaksTheURL(t *testing.T) {
	url := "amqp://user:s3cret@broker:5672/"
	_, err := amqp.Dial("amqp://user:s3cret@[::1")
	if err == nil {
		t.Fatal("expected a parse error")
	}
	for _, e := range []error{err, errors.New(`parse "` + url + `": invalid`)} {
		if got := redact(e).Error(); strings.Contains(got, "s3cret") || strings.Contains(got, "user:") {
			t.Fatalf("redact leaked credentials: %q", got)
		}
	}
	amqpErr := &amqp.Error{Code: 403, Reason: "ACCESS_REFUSED - Login was refused"}
	if got := redact(amqpErr).Error(); !strings.Contains(got, "403") {
		t.Fatalf("redact lost the AMQP reason: %q", got)
	}
}

func TestPublishValidatesAndRespectsContextWhileDisconnected(t *testing.T) {
	c, err := New(Config{URL: "amqp://x"}, Topology{}, discard())
	if err != nil {
		t.Fatal(err)
	}
	if err := c.PublishMessage(context.Background(), "ex", "k", Message{Type: "t"}); !errors.Is(err, ErrInvalidMessage) {
		t.Fatalf("missing id: %v", err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := c.Publish(ctx, "k", Envelope{ID: "1", Type: "t"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("publish while disconnected: %v, want a context deadline", err)
	}
	if c.Connected() {
		t.Fatal("never-started client reports connected")
	}
}

func TestRunStopsOnCancelWhileBrokerUnreachable(t *testing.T) {
	c, err := New(Config{URL: "amqp://guest:guest@127.0.0.1:1/", MinBackoff: 5 * time.Millisecond, MaxBackoff: 20 * time.Millisecond},
		Topology{}, discard())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	consumed := make(chan struct{})
	go func() {
		defer close(consumed)
		c.Consume(ctx, "q", func(context.Context, Delivery) error { return nil })
	}()
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not stop after cancel")
	}
	select {
	case <-consumed:
	case <-time.After(5 * time.Second):
		t.Fatal("Consume did not stop after cancel")
	}
}
