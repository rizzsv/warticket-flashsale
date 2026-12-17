//go:build integration

package mq_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

// retryNames is a private topology like the application's (internal/messaging): a work queue bound to the
// event key and to requeue.<queue>, its DLQ, and one delay queue per delay that dead-letters back via requeue.
type retryNames struct {
	names
	delays []time.Duration
}

func newRetryNames(delays ...time.Duration) retryNames {
	return retryNames{names: newNames(), delays: delays}
}

func (n retryNames) requeueKey() string { return "requeue." + n.queue }

func (n retryNames) retryQueue(_ string, d time.Duration) string {
	return fmt.Sprintf("%s.retry.%dms", n.queue, d.Milliseconds())
}

func (n retryNames) topology() mq.Topology {
	t := n.names.topology()
	t.Queues[0].Bindings = append(t.Queues[0].Bindings, mq.Binding{Exchange: n.exchange, Key: n.requeueKey()})
	for _, d := range n.delays {
		t.Queues = append(t.Queues, mq.Queue{Name: n.retryQueue(n.queue, d), Args: map[string]any{
			"x-message-ttl":             (d + mq.MaxJitter(d)).Milliseconds(),
			"x-dead-letter-exchange":    n.exchange,
			"x-dead-letter-routing-key": n.requeueKey(),
		}})
	}
	return t
}

func (n retryNames) policy(jitter func(time.Duration) time.Duration) mq.RetryPolicy {
	return mq.RetryPolicy{Delays: n.delays, RetryQueue: n.retryQueue, DeadLetterQueue: func(string) string { return n.dlq },
		Jitter: jitter}
}

func noJitter(time.Duration) time.Duration { return 0 }

func startRetryClient(t *testing.T, n retryNames, p mq.RetryPolicy) *mq.Client {
	t.Helper()
	c, err := mq.New(mq.Config{URL: broker.URL, Exchange: n.exchange, MinBackoff: 50 * time.Millisecond,
		MaxBackoff: 500 * time.Millisecond, Retry: p}, n.topology(), discard())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		c.Run(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	eventually(t, "client connected", c.Connected)
	return c
}

// attempts records when each delivery of each message arrived.
type attempts struct {
	mu   sync.Mutex
	at   map[string][]time.Time
	hdrs map[string][]map[string]any
}

func newAttempts() *attempts {
	return &attempts{at: map[string][]time.Time{}, hdrs: map[string][]map[string]any{}}
}

func (a *attempts) record(d mq.Delivery) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.at[d.MessageID] = append(a.at[d.MessageID], time.Now())
	a.hdrs[d.MessageID] = append(a.hdrs[d.MessageID], d.Headers)
	return len(a.at[d.MessageID])
}

func (a *attempts) count(id string) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.at[id])
}

func (a *attempts) times(id string) []time.Time {
	a.mu.Lock()
	defer a.mu.Unlock()
	return append([]time.Time(nil), a.at[id]...)
}

func (a *attempts) headers(id string, i int) map[string]any {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.hdrs[id][i]
}

func publishOne(t *testing.T, c *mq.Client, n retryNames) string {
	t.Helper()
	env := envelope(t, map[string]string{"k": "v"})
	if err := c.Publish(context.Background(), n.key, env); err != nil {
		t.Fatal(err)
	}
	return env.ID
}

// peekOne returns the only message of queue, leaving it there.
func peekOne(t *testing.T, c *mq.Client, queue string) mq.Delivery {
	t.Helper()
	ds, n, err := c.Peek(context.Background(), queue, 10)
	if err != nil || n != 1 || len(ds) != 1 {
		t.Fatalf("peek %s: %d messages (%d returned), err %v; want 1", queue, n, len(ds), err)
	}
	return ds[0]
}

// AC1 (W4-06) at the broker level: a message that keeps failing is handled 4 times, waiting 300 ms, 600 ms and
// 1.2 s between attempts, and then lands in the DLQ with the error, the retry count and the reason.
func TestIntegrationRetriesWithGrowingDelaysThenDeadLetters(t *testing.T) {
	n := newRetryNames(300*time.Millisecond, 600*time.Millisecond, 1200*time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		return errors.New("smtp: connection refused")
	})
	id := publishOne(t, c, n)
	eventually(t, "message in the DLQ", func() bool { return depth(t, n.dlq) == 1 })

	at := seen.times(id)
	if len(at) != 4 {
		t.Fatalf("%d attempts, want 4 (1 + 3 retries)", len(at))
	}
	var prev time.Duration
	for i, d := range n.delays {
		gap := at[i+1].Sub(at[i])
		if gap < d-20*time.Millisecond || gap > d+time.Second || gap <= prev {
			t.Fatalf("gap before attempt %d = %s, want about %s and longer than the previous %s", i+2, gap, d, prev)
		}
		prev = gap
		if got := mq.RetryCount(seen.headers(id, i+1)); got != i+1 {
			t.Fatalf("attempt %d carries %s=%d", i+2, mq.HeaderRetryCount, got)
		}
		t.Logf("attempt %d after %s (delay %s)", i+2, gap.Round(time.Millisecond), d)
	}
	dead := peekOne(t, c, n.dlq)
	h := dead.Headers
	if dead.MessageID != id || mq.RetryCount(h) != 3 || mq.HeaderString(h, mq.HeaderDeadLetterReason) != mq.ReasonRetriesExhausted ||
		mq.HeaderString(h, mq.HeaderLastError) != "smtp: connection refused" || mq.HeaderString(h, mq.HeaderDeadLetteredAt) == "" {
		t.Fatalf("dead letter %s headers %v", dead.MessageID, h)
	}
	if _, ok := h["x-death"]; ok {
		t.Fatal("dead letter carries x-death from the delay queues")
	}
	for _, d := range n.delays {
		if depth(t, n.retryQueue(n.queue, d)) != 0 {
			t.Fatalf("delay queue %s not empty", n.retryQueue(n.queue, d))
		}
	}
	if depth(t, n.queue) != 0 || seen.count(id) != 4 {
		t.Fatal("message handled again after dead-lettering")
	}
}

// Jitter is added on top of the delay, never more than a fifth of it.
func TestIntegrationRetryWaitsForTheJitterToo(t *testing.T) {
	n := newRetryNames(500 * time.Millisecond)
	c := startRetryClient(t, n, n.policy(func(d time.Duration) time.Duration { return time.Hour })) // clamped to d/5
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		if seen.record(d) == 1 {
			return errors.New("busy")
		}
		return nil
	})
	id := publishOne(t, c, n)
	eventually(t, "second attempt", func() bool { return seen.count(id) == 2 })
	at := seen.times(id)
	if gap := at[1].Sub(at[0]); gap < 580*time.Millisecond || gap > 1600*time.Millisecond {
		t.Fatalf("gap %s, want 500 ms + 100 ms jitter", gap)
	}
}

// AC3: a permanent error goes to the DLQ on the first attempt, without retries.
func TestIntegrationPermanentErrorSkipsRetries(t *testing.T) {
	n := newRetryNames(200*time.Millisecond, 400*time.Millisecond, 800*time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		return mq.Permanent(errors.New("invalid JSON"))
	})
	id := publishOne(t, c, n)
	eventually(t, "message in the DLQ", func() bool { return depth(t, n.dlq) == 1 })
	h := peekOne(t, c, n.dlq).Headers
	if seen.count(id) != 1 || mq.RetryCount(h) != 0 || mq.HeaderString(h, mq.HeaderDeadLetterReason) != mq.ReasonPermanent ||
		mq.HeaderString(h, mq.HeaderLastError) != "permanent failure: invalid JSON" {
		t.Fatalf("%d attempts, headers %v", seen.count(id), h)
	}
}

// A transient failure that clears up is retried and then acknowledged; nothing reaches the DLQ.
func TestIntegrationRetrySucceedsBeforeTheLimit(t *testing.T) {
	n := newRetryNames(200*time.Millisecond, 400*time.Millisecond, 800*time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	seen := newAttempts()
	var done atomic.Int32
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		if seen.record(d) <= 2 {
			return errors.New("db busy")
		}
		done.Add(1)
		return nil
	})
	id := publishOne(t, c, n)
	eventually(t, "handled", func() bool { return done.Load() == 1 })
	if seen.count(id) != 3 || mq.RetryCount(seen.headers(id, 2)) != 2 || depth(t, n.dlq) != 0 || depth(t, n.queue) != 0 {
		t.Fatalf("%d attempts, dlq %d", seen.count(id), depth(t, n.dlq))
	}
}

// AC4: a poison message and a message waiting for its retry do not hold up the rest of the queue.
func TestIntegrationFailingMessagesDoNotBlockTheQueue(t *testing.T) {
	n := newRetryNames(2*time.Second, 4*time.Second, 8*time.Second)
	c := startRetryClient(t, n, n.policy(noJitter))
	poison, slow := uuid.NewString(), uuid.NewString()
	var good atomic.Int32
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		switch d.MessageID {
		case poison:
			return mq.Permanent(errors.New("cannot decode"))
		case slow:
			return errors.New("smtp down")
		}
		good.Add(1)
		return nil
	})
	ctx := context.Background()
	for _, id := range []string{poison, slow} {
		if err := c.PublishMessage(ctx, n.exchange, n.key, mq.Message{ID: id, Type: "thing.happened", Body: []byte("{")}); err != nil {
			t.Fatal(err)
		}
	}
	for range 50 {
		publishOne(t, c, n)
	}
	eventually(t, "50 good messages", func() bool { return good.Load() == 50 })
	// All 50 were handled while the slow message still waits for its first retry (2 s).
	if seen.count(slow) != 1 || depth(t, n.retryQueue(n.queue, n.delays[0])) != 1 {
		t.Fatalf("slow message attempts %d", seen.count(slow))
	}
	eventually(t, "poison in the DLQ", func() bool { return depth(t, n.dlq) == 1 })
	if seen.count(poison) != 1 {
		t.Fatalf("poison handled %d times", seen.count(poison))
	}
}

// Two consumers on one queue: every message is retried once and handled once more, by either of them.
func TestIntegrationCompetingConsumersRetryEachMessageOnce(t *testing.T) {
	n := newRetryNames(200*time.Millisecond, 400*time.Millisecond, 800*time.Millisecond)
	c1 := startRetryClient(t, n, n.policy(noJitter))
	c2 := startRetryClient(t, n, n.policy(noJitter))
	seen := newAttempts()
	var ok atomic.Int32
	h := func(_ context.Context, d mq.Delivery) error {
		if seen.record(d) == 1 {
			return errors.New("first try fails")
		}
		ok.Add(1)
		return nil
	}
	consume(t, c1, n.queue, h)
	consume(t, c2, n.queue, h)
	ids := make([]string, 100)
	for i := range ids {
		ids[i] = publishOne(t, c1, n)
	}
	eventually(t, "100 messages handled", func() bool { return ok.Load() == 100 })
	for _, id := range ids {
		if seen.count(id) != 2 {
			t.Fatalf("message %s handled %d times, want 2", id, seen.count(id))
		}
	}
	if depth(t, n.dlq) != 0 {
		t.Fatal("DLQ not empty")
	}
}

// A retry waiting in a delay queue survives the consumer going away and the broker restarting.
func TestIntegrationPendingRetrySurvivesConsumerAndBrokerRestart(t *testing.T) {
	n := newRetryNames(3 * time.Second)
	c := startRetryClient(t, n, n.policy(noJitter))
	seen := newAttempts()
	h := func(_ context.Context, d mq.Delivery) error {
		if seen.record(d) == 1 {
			return errors.New("transient")
		}
		return nil
	}
	stop := consume(t, c, n.queue, h)
	id := publishOne(t, c, n)
	eventually(t, "message waiting for its retry", func() bool { return depth(t, n.retryQueue(n.queue, n.delays[0])) == 1 })
	stop()

	ctx, cancel := context.WithTimeout(context.Background(), waitForRestart)
	defer cancel()
	if err := broker.Stop(ctx); err != nil {
		t.Fatal(err)
	}
	if err := broker.Start(ctx); err != nil {
		t.Fatal(err)
	}
	eventuallyWithin(t, waitForRestart, "client reconnected", c.Connected)
	consume(t, c, n.queue, h)
	eventuallyWithin(t, waitForRestart, "retried after the restart", func() bool { return seen.count(id) == 2 })
	if depth(t, n.dlq) != 0 || depth(t, n.queue) != 0 {
		t.Fatal("queues not empty")
	}
}

// If the retry copy cannot be routed (its delay queue was deleted by hand), the message is rejected to the
// dead-letter exchange instead of being acknowledged and lost.
func TestIntegrationUnroutableRetryFallsBackToTheDeadLetterExchange(t *testing.T) {
	n := newRetryNames(200 * time.Millisecond)
	p := n.policy(noJitter)
	p.RetryQueue = func(string, time.Duration) string { return n.queue + ".retry.missing" }
	c := startRetryClient(t, n, p)
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		return errors.New("transient")
	})
	id := publishOne(t, c, n)
	eventually(t, "message in the DLQ", func() bool { return depth(t, n.dlq) == 1 })
	dead := peekOne(t, c, n.dlq)
	if dead.MessageID != id || seen.count(id) != 1 || mq.HeaderString(dead.Headers, "x-first-death-reason") != "rejected" {
		t.Fatalf("dead letter %s, attempts %d, headers %v", dead.MessageID, seen.count(id), dead.Headers)
	}
}

func TestIntegrationMandatoryPublishReportsUnroutable(t *testing.T) {
	n := newRetryNames(200 * time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	ctx := context.Background()
	err := c.PublishMessage(ctx, "", "no.such.queue."+uuid.NewString(), mq.Message{ID: uuid.NewString(), Type: "x", Body: []byte("{}"), Mandatory: true})
	if !errors.Is(err, mq.ErrUnroutable) {
		t.Fatalf("err = %v, want ErrUnroutable", err)
	}
	if err := c.PublishMessage(ctx, "", n.dlq, mq.Message{ID: uuid.NewString(), Type: "x", Body: []byte("{}"), Mandatory: true}); err != nil {
		t.Fatalf("routable mandatory publish: %v", err)
	}
}

// Peek leaves the messages in place and in order; Replay moves them back to the work queue with a fresh retry
// budget, where they are handled.
func TestIntegrationPeekThenReplay(t *testing.T) {
	n := newRetryNames(200 * time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	var fixed atomic.Bool
	seen := newAttempts()
	var handled atomic.Int32
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		if !fixed.Load() {
			return errors.New("smtp down")
		}
		handled.Add(1)
		return nil
	})
	ids := []string{publishOne(t, c, n), publishOne(t, c, n), publishOne(t, c, n)}
	eventually(t, "3 messages in the DLQ", func() bool { return depth(t, n.dlq) == 3 })

	// W5-03: the dashboard's count reads the depth without taking any message.
	for range 2 {
		depths, err := c.QueueDepths(context.Background(), n.dlq, n.queue)
		if err != nil || depths[n.dlq] != 3 || depths[n.queue] != 0 {
			t.Fatalf("QueueDepths = %v, %v", depths, err)
		}
	}
	if _, err := c.QueueDepths(context.Background(), n.dlq, "no.such.queue"); err == nil {
		t.Fatal("QueueDepths of a missing queue: no error")
	}

	for range 2 {
		ds, total, err := c.Peek(context.Background(), n.dlq, 2)
		if err != nil || total != 3 || len(ds) != 2 {
			t.Fatalf("peek: %d of %d, err %v", len(ds), total, err)
		}
		if got := map[string]bool{ds[0].MessageID: true, ds[1].MessageID: true}; len(got) != 2 {
			t.Fatalf("peek returned %v", got)
		}
		eventually(t, "peeked messages back in the DLQ", func() bool { return depth(t, n.dlq) == 3 })
	}

	fixed.Store(true)
	res, err := c.Replay(context.Background(), n.dlq, n.exchange, n.requeueKey(), 100)
	if err != nil || res.Replayed != 3 || res.Remaining != 0 || res.ID == "" {
		t.Fatalf("replay %+v, err %v", res, err)
	}
	eventually(t, "3 replayed messages handled", func() bool { return handled.Load() == 3 })
	for _, id := range ids {
		h := seen.headers(id, seen.count(id)-1)
		if seen.count(id) != 3 || mq.ReplayCount(h) != 1 || mq.RetryCount(h) != 0 || mq.HeaderString(h, mq.HeaderReplayID) != res.ID {
			t.Fatalf("message %s: %d attempts, last headers %v", id, seen.count(id), h)
		}
	}
	if depth(t, n.dlq) != 0 || depth(t, n.queue) != 0 {
		t.Fatal("queues not empty")
	}
}

// A replayed message that fails again returns to the DLQ once; the replay run does not pick it up again.
func TestIntegrationReplayOfAStillFailingMessageDoesNotLoop(t *testing.T) {
	n := newRetryNames(200 * time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		return mq.Permanent(errors.New("still broken"))
	})
	id := publishOne(t, c, n)
	eventually(t, "message in the DLQ", func() bool { return depth(t, n.dlq) == 1 })
	res, err := c.Replay(context.Background(), n.dlq, n.exchange, n.requeueKey(), 100)
	if err != nil || res.Replayed != 1 {
		t.Fatalf("replay %+v, err %v", res, err)
	}
	eventually(t, "message back in the DLQ", func() bool { return depth(t, n.dlq) == 1 && seen.count(id) == 2 })
	h := peekOne(t, c, n.dlq).Headers
	if mq.ReplayCount(h) != 1 || mq.HeaderString(h, mq.HeaderDeadLetterReason) != mq.ReasonPermanent {
		t.Fatalf("headers %v", h)
	}
}

// Two replays at once move every message exactly once.
func TestIntegrationConcurrentReplaysMoveEachMessageOnce(t *testing.T) {
	n := newRetryNames(200 * time.Millisecond)
	c := startRetryClient(t, n, n.policy(noJitter))
	ctx := context.Background()
	want := map[string]bool{}
	for range 200 {
		id := uuid.NewString()
		want[id] = true
		if err := c.PublishMessage(ctx, "", n.dlq, mq.Message{ID: id, Type: "thing.happened", Body: []byte("{}")}); err != nil {
			t.Fatal(err)
		}
	}
	var wg sync.WaitGroup
	results := make([]mq.ReplayResult, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			results[i], errs[i] = c.Replay(ctx, n.dlq, n.exchange, n.requeueKey(), 1000)
		}()
	}
	wg.Wait()
	if errs[0] != nil || errs[1] != nil || results[0].Replayed+results[1].Replayed != 200 {
		t.Fatalf("replays %+v, errors %v %v", results, errs[0], errs[1])
	}
	t.Logf("replay split %d/%d", results[0].Replayed, results[1].Replayed)
	seen := newAttempts()
	consume(t, c, n.queue, func(_ context.Context, d mq.Delivery) error {
		seen.record(d)
		return nil
	})
	eventually(t, "200 replayed messages consumed", func() bool {
		seen.mu.Lock()
		defer seen.mu.Unlock()
		return len(seen.at) == 200
	})
	for id := range want {
		if seen.count(id) != 1 {
			t.Fatalf("message %s consumed %d times", id, seen.count(id))
		}
	}
	if depth(t, n.dlq) != 0 {
		t.Fatal("DLQ not empty")
	}
}
