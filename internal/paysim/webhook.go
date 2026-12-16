package paysim

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/platform/webhooksig"
)

const (
	// maxDrainBytes bounds how much of a webhook response is read before the connection is reused.
	maxDrainBytes = 4 << 10
	// maxBackoff caps the exponential retry delay.
	maxBackoff = 30 * time.Second
)

// Webhook statuses sent to the API.
const (
	EventPaid   = "PAID"
	EventFailed = "FAILED"
)

// Event is the webhook payload. Duplicates and retries of one event carry identical bytes and the same
// EventID, so the receiver can deduplicate on event_id.
type Event struct {
	EventID    string     `json:"event_id"`
	PaymentRef string     `json:"payment_ref"`
	OrderID    uuid.UUID  `json:"order_id"`
	Status     string     `json:"status"`
	AmountIDR  int64      `json:"amount"`
	PaidAt     *time.Time `json:"paid_at"`
}

// DispatcherConfig tunes webhook delivery.
type DispatcherConfig struct {
	// Timeout bounds each delivery attempt (connect, write, wait and read).
	Timeout time.Duration
	// MaxAttempts is the number of attempts per delivery, including the first.
	MaxAttempts int
	// BackoffBase is the delay before the second attempt; it doubles for each later one.
	BackoffBase time.Duration
}

// Dispatcher delivers signed webhooks in the background.
type Dispatcher struct {
	cfg    DispatcherConfig
	client *http.Client
	signer *webhooksig.Signer
	log    *slog.Logger
	now    func() time.Time

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu     sync.Mutex
	closed bool
}

// NewDispatcher returns a Dispatcher. It never uses http.DefaultClient and does not follow redirects.
func NewDispatcher(cfg DispatcherConfig, signer *webhooksig.Signer, log *slog.Logger) (*Dispatcher, error) {
	if cfg.Timeout <= 0 || cfg.MaxAttempts < 1 || cfg.BackoffBase <= 0 {
		return nil, errors.New("dispatcher needs a positive timeout, backoff and at least one attempt")
	}
	if signer == nil {
		return nil, errors.New("dispatcher needs a signer")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Dispatcher{
		cfg: cfg,
		client: &http.Client{
			Timeout: cfg.Timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		signer: signer,
		log:    log,
		now:    time.Now,
		ctx:    ctx,
		cancel: cancel,
	}, nil
}

// Schedule delivers ev to callbackURL after delay. It returns immediately.
func (d *Dispatcher) Schedule(callbackURL string, ev Event, delay time.Duration) {
	body, err := json.Marshal(ev)
	if err != nil {
		d.log.Error("encode webhook", slog.String("event_id", ev.EventID), slog.String("error", err.Error()))
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		d.log.Warn("webhook dropped: simulator shutting down", slog.String("event_id", ev.EventID))
		return
	}
	d.wg.Add(1)
	go func() {
		defer d.wg.Done()
		if !sleepCtx(d.ctx, delay) {
			d.log.Warn("webhook dropped before delivery: simulator shutting down", slog.String("event_id", ev.EventID))
			return
		}
		if err := d.deliver(d.ctx, callbackURL, ev, body); err != nil {
			d.log.Error("webhook delivery gave up", slog.String("event_id", ev.EventID),
				slog.String("payment_ref", ev.PaymentRef), slog.String("error", err.Error()))
		}
	}()
}

// Shutdown stops accepting webhooks and waits for pending deliveries until ctx ends, then cancels the rest.
func (d *Dispatcher) Shutdown(ctx context.Context) error {
	d.mu.Lock()
	d.closed = true
	d.mu.Unlock()

	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		d.cancel()
		return nil
	case <-ctx.Done():
		d.cancel()
		<-done
		return fmt.Errorf("pending webhooks canceled: %w", ctx.Err())
	}
}

// deliver posts body until a 2xx answer or MaxAttempts. Each attempt is re-signed with the current time so
// that a delivery retried for a while is not rejected as stale; the body bytes never change.
func (d *Dispatcher) deliver(ctx context.Context, callbackURL string, ev Event, body []byte) error {
	var lastErr error
	for attempt := 1; attempt <= d.cfg.MaxAttempts; attempt++ {
		status, err := d.post(ctx, callbackURL, body)
		if err == nil && status >= 200 && status < 300 {
			d.log.Info("webhook delivered", slog.String("event_id", ev.EventID), slog.String("status", ev.Status),
				slog.Int("attempt", attempt), slog.Int("http_status", status))
			return nil
		}
		if err == nil {
			err = fmt.Errorf("callback answered %d", status)
		}
		lastErr = err
		d.log.Warn("webhook attempt failed", slog.String("event_id", ev.EventID), slog.Int("attempt", attempt),
			slog.String("error", err.Error()))
		if attempt == d.cfg.MaxAttempts {
			break
		}
		if !sleepCtx(ctx, backoff(d.cfg.BackoffBase, attempt)) {
			return fmt.Errorf("canceled after %d attempt(s): %w", attempt, ctx.Err())
		}
	}
	return fmt.Errorf("%d attempt(s) failed, last: %w", d.cfg.MaxAttempts, lastErr)
}

func (d *Dispatcher) post(ctx context.Context, callbackURL string, body []byte) (int, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, callbackURL, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build webhook request: %w", err)
	}
	ts, sig := d.signer.Sign(d.now(), body)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(webhooksig.HeaderTimestamp, ts)
	req.Header.Set(webhooksig.HeaderSignature, sig)

	resp, err := d.client.Do(req)
	if err != nil {
		return 0, err
	}
	_, drainErr := io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrainBytes))
	closeErr := resp.Body.Close()
	if err := errors.Join(drainErr, closeErr); err != nil {
		// The status line already arrived; a broken body only affects connection reuse.
		d.log.Debug("webhook response body", slog.String("error", err.Error()))
	}
	return resp.StatusCode, nil
}

// backoff returns base * 2^(attempt-1), capped at maxBackoff.
func backoff(base time.Duration, attempt int) time.Duration {
	delay := base
	for i := 1; i < attempt && delay < maxBackoff; i++ {
		delay *= 2
	}
	return min(delay, maxBackoff)
}

// sleepCtx waits for d or until ctx ends; it reports whether the full delay elapsed.
func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
