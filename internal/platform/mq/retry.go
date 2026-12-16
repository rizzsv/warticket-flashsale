package mq

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strconv"
	"strings"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// ErrPermanent marks a failure that retrying cannot fix: an invalid payload, data that does not exist, a state
// that will not change. A handler error that wraps it goes to the dead-letter queue at once (W4-06).
var ErrPermanent = errors.New("permanent failure")

// Permanent wraps err so that errors.Is(err, ErrPermanent) holds. nil stays nil.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("%w: %w", ErrPermanent, err)
}

// Headers the consumer writes on messages it retries or dead-letters, and replay writes on messages it moves back.
const (
	// HeaderRetryCount is how many times the message has been scheduled for retry (0 for a first delivery).
	HeaderRetryCount = "x-retry-count"
	// HeaderLastError is the last handler error, truncated to maxErrorLen bytes.
	HeaderLastError = "x-last-error"
	// HeaderDeadLetterReason is ReasonPermanent or ReasonRetriesExhausted.
	HeaderDeadLetterReason = "x-dead-letter-reason"
	// HeaderDeadLetteredAt is when the message entered the dead-letter queue (RFC 3339, UTC).
	HeaderDeadLetteredAt = "x-dead-lettered-at"
	// HeaderReplayCount is how many times the message has been replayed from the dead-letter queue.
	HeaderReplayCount = "x-replay-count"
	// HeaderReplayedAt is when the message was last replayed (RFC 3339, UTC).
	HeaderReplayedAt = "x-replayed-at"
	// HeaderReplayID identifies one replay run, so a run never takes the same message twice.
	HeaderReplayID = "x-replay-id"
)

// Dead-letter reasons.
const (
	ReasonPermanent        = "permanent"
	ReasonRetriesExhausted = "retries-exhausted"
)

// maxErrorLen bounds HeaderLastError: errors can be long, and headers travel with every copy of the message.
const maxErrorLen = 512

// RetryPolicy retries failed deliveries through delay queues and then dead-letters them (W4-06).
//
// A handler error that is not ErrPermanent sends the message to RetryQueue(queue, Delays[n]) with a per-message
// TTL of Delays[n] plus jitter, where n is how often it was retried before; that queue dead-letters it back to
// the work queue when the TTL ends. After len(Delays) retries, or on ErrPermanent, the message goes to
// DeadLetterQueue(queue). Every step publishes the new copy with a publisher confirm before acknowledging the
// old one, so a crash in between duplicates a message (consumers are idempotent) but never loses one.
type RetryPolicy struct {
	// Delays are the waits before retry 1, 2, …; usually increasing. Empty disables retries: failures are
	// rejected to the queue's x-dead-letter-exchange as before W4-06.
	Delays []time.Duration
	// RetryQueue names the delay queue of queue for one delay.
	RetryQueue func(queue string, delay time.Duration) string
	// DeadLetterQueue names the dead-letter queue of queue.
	DeadLetterQueue func(queue string) string
	// Jitter returns the extra wait added to delay; it is clamped to [0, MaxJitter(delay)]. nil means a uniform
	// random extra in that range, so messages that failed together do not all come back together.
	Jitter func(delay time.Duration) time.Duration
}

// MaxJitter is the largest extra wait added to delay: a fifth of it. Delay queues cap their TTL at
// delay + MaxJitter(delay), so a message never waits longer than that.
func MaxJitter(delay time.Duration) time.Duration { return delay / 5 }

func (p RetryPolicy) enabled() bool {
	return len(p.Delays) > 0 && p.RetryQueue != nil && p.DeadLetterQueue != nil
}

// MaxAttempts is how often a message is handled at most before it is dead-lettered: once plus every retry.
func (p RetryPolicy) MaxAttempts() int { return len(p.Delays) + 1 }

// decision is what happens to a delivery whose handler failed.
type decision struct {
	retry  bool
	delay  time.Duration // without jitter; only when retry
	reason string        // only when !retry
}

// decide classifies a failure of a delivery that was retried retries times before.
func (p RetryPolicy) decide(err error, retries int) decision {
	switch {
	case errors.Is(err, ErrPermanent):
		return decision{reason: ReasonPermanent}
	case retries < 0:
		return decision{retry: true, delay: p.Delays[0]}
	case retries >= len(p.Delays):
		return decision{reason: ReasonRetriesExhausted}
	default:
		return decision{retry: true, delay: p.Delays[retries]}
	}
}

func (p RetryPolicy) jitter(delay time.Duration) time.Duration {
	limit := MaxJitter(delay)
	var j time.Duration
	if p.Jitter != nil {
		j = p.Jitter(delay)
	} else if limit > 0 {
		if n, err := rand.Int(rand.Reader, big.NewInt(int64(limit)+1)); err == nil {
			j = time.Duration(n.Int64())
		}
	}
	return min(max(j, 0), limit)
}

// expiration is the AMQP per-message TTL: whole milliseconds as a decimal string, at least 1.
func expiration(d time.Duration) string {
	return strconv.FormatInt(max(d.Milliseconds(), 1), 10)
}

// RetryCount reads HeaderRetryCount; a missing or malformed value counts as 0.
func RetryCount(headers map[string]any) int { return intHeader(headers, HeaderRetryCount) }

// ReplayCount reads HeaderReplayCount; a missing or malformed value counts as 0.
func ReplayCount(headers map[string]any) int { return intHeader(headers, HeaderReplayCount) }

func intHeader(headers map[string]any, key string) int {
	var n int64
	switch v := headers[key].(type) {
	case int:
		n = int64(v)
	case int8:
		n = int64(v)
	case int16:
		n = int64(v)
	case int32:
		n = int64(v)
	case int64:
		n = v
	case uint8:
		n = int64(v)
	case uint16:
		n = int64(v)
	case uint32:
		n = int64(v)
	case string:
		parsed, err := strconv.ParseInt(v, 10, 32)
		if err != nil {
			return 0
		}
		n = parsed
	}
	if n < 0 || n > 1<<20 {
		return 0
	}
	return int(n)
}

// HeaderString reads a string header; anything else is "".
func HeaderString(headers map[string]any, key string) string {
	if s, ok := headers[key].(string); ok {
		return s
	}
	return ""
}

// carryHeaders copies the headers of a message that is published again, without the x-death bookkeeping the
// broker adds when it dead-letters (it belongs to the old copy) and without the keys in drop.
func carryHeaders(in map[string]any, drop ...string) map[string]any {
	out := make(map[string]any, len(in)+4)
	for k, v := range in {
		if k == "x-death" || strings.HasPrefix(k, "x-first-death-") || strings.HasPrefix(k, "x-last-death-") {
			continue
		}
		out[k] = v
	}
	for _, k := range drop {
		delete(out, k)
	}
	return out
}

// truncateError keeps HeaderLastError short and valid UTF-8.
func truncateError(err error) string {
	s := strings.ToValidUTF8(err.Error(), "?")
	if len(s) <= maxErrorLen {
		return s
	}
	return strings.ToValidUTF8(s[:maxErrorLen], "") + "…" // drops a rune cut in half
}

// fail handles a delivery whose handler returned err: it publishes the next copy (retry or dead-letter) and then
// acknowledges d. If the copy cannot be published, d is rejected to the queue's x-dead-letter-exchange instead,
// which also ends in the dead-letter queue, so the message is never dropped.
func (c *Client) fail(ctx context.Context, queue string, d amqp.Delivery, err error, attrs []any) error {
	p := c.cfg.Retry
	retries := RetryCount(d.Headers)
	dec := p.decide(err, retries)
	msg := Message{ID: d.MessageId, Type: d.Type, Body: d.Body, Headers: carryHeaders(d.Headers), Mandatory: true}
	msg.Headers[HeaderLastError] = truncateError(err)
	attrs = append(attrs, slog.String("error", truncateError(err)), slog.Int("attempt", retries+1),
		slog.Int("max_attempts", p.MaxAttempts()))

	var target string
	if dec.retry {
		wait := dec.delay + p.jitter(dec.delay)
		target = p.RetryQueue(queue, dec.delay)
		msg.Headers[HeaderRetryCount] = int64(retries + 1)
		msg.Expiration = expiration(wait)
		attrs = append(attrs, slog.Duration("retry_in", wait), slog.String("retry_queue", target))
	} else {
		target = p.DeadLetterQueue(queue)
		msg.Headers[HeaderRetryCount] = int64(retries)
		msg.Headers[HeaderDeadLetterReason] = dec.reason
		msg.Headers[HeaderDeadLetteredAt] = time.Now().UTC().Format(time.RFC3339Nano)
		attrs = append(attrs, slog.String("reason", dec.reason), slog.String("dead_letter_queue", target))
	}

	// The default exchange routes to the queue named by the routing key; the topology declares every retry and
	// dead-letter queue on connect. Mandatory: should one be missing (deleted by hand), the copy fails with
	// ErrUnroutable and the original is rejected to the dead-letter exchange below instead of being lost.
	if pubErr := c.PublishMessage(ctx, "", target, msg); pubErr != nil {
		if ctx.Err() != nil {
			c.log.Info("message requeued on shutdown", attrs...)
			return d.Nack(false, true)
		}
		c.log.Error("could not publish failed message; rejecting it to the dead-letter exchange",
			append(attrs, slog.String("publish_error", pubErr.Error()))...)
		return d.Nack(false, false)
	}
	if dec.retry {
		c.log.Warn("message scheduled for retry", attrs...)
	} else {
		c.log.Error("message moved to the dead-letter queue", attrs...)
	}
	return d.Ack(false)
}
