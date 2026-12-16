package mq

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func policy(delays ...time.Duration) RetryPolicy {
	return RetryPolicy{Delays: delays, RetryQueue: func(q string, d time.Duration) string { return fmt.Sprintf("%s.retry.%s", q, d) },
		DeadLetterQueue: func(q string) string { return q + ".dlq" }}
}

// W4-06: transient failures walk the delays in order, then the message is dead-lettered; permanent failures are
// dead-lettered at once.
func TestDecide(t *testing.T) {
	p := policy(5*time.Second, 30*time.Second, 2*time.Minute)
	transient := errors.New("smtp down")
	permanent := Permanent(errors.New("bad json"))
	cases := []struct {
		err     error
		retries int
		want    decision
	}{
		{transient, 0, decision{retry: true, delay: 5 * time.Second}},
		{transient, 1, decision{retry: true, delay: 30 * time.Second}},
		{transient, 2, decision{retry: true, delay: 2 * time.Minute}},
		{transient, 3, decision{reason: ReasonRetriesExhausted}},
		{transient, 99, decision{reason: ReasonRetriesExhausted}},
		{transient, -1, decision{retry: true, delay: 5 * time.Second}},
		{permanent, 0, decision{reason: ReasonPermanent}},
		{fmt.Errorf("wrapped: %w", permanent), 1, decision{reason: ReasonPermanent}},
	}
	for _, c := range cases {
		if got := p.decide(c.err, c.retries); got != c.want {
			t.Errorf("decide(%v, %d) = %+v, want %+v", c.err, c.retries, got, c.want)
		}
	}
	if p.MaxAttempts() != 4 || !p.enabled() || (RetryPolicy{}).enabled() || policy().enabled() {
		t.Fatal("MaxAttempts / enabled")
	}
}

func TestPermanent(t *testing.T) {
	if Permanent(nil) != nil {
		t.Fatal("Permanent(nil) != nil")
	}
	base := errors.New("order not found")
	err := Permanent(base)
	if !errors.Is(err, ErrPermanent) || !errors.Is(err, base) || err.Error() != "permanent failure: order not found" {
		t.Fatalf("Permanent: %v", err)
	}
}

func TestJitterIsClampedToAFifthOfTheDelay(t *testing.T) {
	d := 10 * time.Second
	for name, f := range map[string]func(time.Duration) time.Duration{
		"too large": func(time.Duration) time.Duration { return time.Hour },
		"negative":  func(time.Duration) time.Duration { return -time.Second },
		"exact":     func(time.Duration) time.Duration { return time.Second },
	} {
		p := policy(d)
		p.Jitter = f
		got := p.jitter(d)
		want := map[string]time.Duration{"too large": 2 * time.Second, "negative": 0, "exact": time.Second}[name]
		if got != want {
			t.Errorf("%s: jitter %s, want %s", name, got, want)
		}
	}
	p := policy(d) // default: random in [0, d/5]
	seen := map[bool]bool{}
	for range 200 {
		j := p.jitter(d)
		if j < 0 || j > MaxJitter(d) {
			t.Fatalf("jitter %s outside [0, %s]", j, MaxJitter(d))
		}
		seen[j > MaxJitter(d)/2] = true
	}
	if len(seen) != 2 {
		t.Fatal("default jitter does not spread")
	}
}

func TestExpiration(t *testing.T) {
	for d, want := range map[time.Duration]string{5 * time.Second: "5000", 1500 * time.Microsecond: "1", 0: "1", 2*time.Minute + 24*time.Second: "144000"} {
		if got := expiration(d); got != want {
			t.Errorf("expiration(%s) = %s, want %s", d, got, want)
		}
	}
}

func TestRetryCountReadsBrokerIntegerTypes(t *testing.T) {
	for v, want := range map[any]int{int8(2): 2, int16(3): 3, int32(4): 4, int64(5): 5, int(6): 6, uint8(7): 7, uint16(8): 8,
		uint32(9): 9, "3": 3, "x": 0, int64(-1): 0, int64(1 << 40): 0, 1.5: 0, nil: 0} {
		if got := RetryCount(map[string]any{HeaderRetryCount: v}); got != want {
			t.Errorf("RetryCount(%T %v) = %d, want %d", v, v, got, want)
		}
	}
	if RetryCount(nil) != 0 || ReplayCount(map[string]any{HeaderReplayCount: int64(2)}) != 2 {
		t.Fatal("missing headers")
	}
}

func TestCarryHeadersDropsBrokerBookkeeping(t *testing.T) {
	in := map[string]any{"x-death": []any{}, "x-first-death-queue": "q", "x-last-death-reason": "expired", "trace": "t",
		HeaderRetryCount: int64(2), HeaderReplayCount: int64(1)}
	out := carryHeaders(in, HeaderRetryCount)
	if len(out) != 2 || out["trace"] != "t" || out[HeaderReplayCount] != int64(1) {
		t.Fatalf("carryHeaders = %v", out)
	}
	if len(in) != 6 {
		t.Fatal("input modified")
	}
}

func TestTruncateErrorKeepsValidUTF8(t *testing.T) {
	short := errors.New("smtp: connection refused")
	if truncateError(short) != short.Error() {
		t.Fatal("short error changed")
	}
	long := errors.New(strings.Repeat("é", 400)) // 800 bytes; the cut falls inside a rune
	got := truncateError(long)
	if !utf8.ValidString(got) || len(got) > maxErrorLen+len("…") || !strings.HasSuffix(got, "…") {
		t.Fatalf("truncated to %d bytes, valid %v", len(got), utf8.ValidString(got))
	}
	if !utf8.ValidString(truncateError(errors.New("bad \xff byte"))) {
		t.Fatal("invalid UTF-8 kept")
	}
}
