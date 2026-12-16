// Package mq is a small RabbitMQ client built on amqp091-go: one supervised connection that reconnects with
// backoff and redeclares the topology after every reconnect, a publisher that waits for publisher confirms, and
// consumers with manual acknowledgement and a prefetch limit. AMQP channels are not safe for concurrent use, so
// the publish channel is guarded by a mutex and every consumer owns its channel.
package mq

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"strings"
	"sync"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

var (
	// ErrNotConfirmed means the broker nacked a publish or the channel closed before confirming it. The message
	// may or may not have been routed; callers must treat the publish as failed and may retry.
	ErrNotConfirmed = errors.New("mq: publish not confirmed by the broker")
	// ErrUnroutable means a mandatory message reached no queue; the broker returned it instead of storing it.
	ErrUnroutable = errors.New("mq: message is unroutable")
	// ErrInvalidMessage means a message is missing its id or type.
	ErrInvalidMessage = errors.New("mq: message needs an id and a type")
)

// Defaults for Config.
const (
	DefaultPrefetch   = 20
	DefaultMinBackoff = 250 * time.Millisecond
	DefaultMaxBackoff = 10 * time.Second
)

// Config configures a Client.
type Config struct {
	// URL is the AMQP URL. It may carry credentials, so it is never logged.
	URL string
	// Exchange is the exchange Publish sends to.
	Exchange string
	// Prefetch bounds unacknowledged deliveries per consumer (basic.qos). Default 20.
	Prefetch int
	// MinBackoff and MaxBackoff bound the reconnect delay, which doubles after each failed attempt.
	MinBackoff time.Duration
	MaxBackoff time.Duration
	// Retry sends failed deliveries through delay queues to a dead-letter queue (W4-06). The zero value rejects
	// failures to the queue's x-dead-letter-exchange instead.
	Retry RetryPolicy
}

// Envelope is the JSON body of every message.
type Envelope struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	OccurredAt time.Time       `json:"occurred_at"`
	Payload    json.RawMessage `json:"payload"`
	TraceID    string          `json:"trace_id,omitempty"`
}

// Message is what goes on the wire. Publish fills it from an Envelope; PublishMessage sends it as is.
type Message struct {
	ID      string
	Type    string
	Body    []byte
	Headers map[string]any
	// Expiration is the per-message TTL in milliseconds as a decimal string, or empty for none.
	Expiration string
	// Mandatory makes PublishMessage fail with ErrUnroutable when no queue takes the message. Without it the
	// broker confirms and drops such a message.
	Mandatory bool
}

// Client is one supervised AMQP connection. Start Run in a goroutine; Publish and Consume wait for it.
type Client struct {
	cfg  Config
	topo Topology
	log  *slog.Logger

	mu    sync.Mutex
	conn  *amqp.Connection
	pub   *amqp.Channel
	ready chan struct{} // closed while connected; replaced after a disconnect
	// returns receives mandatory messages the broker could not route on pub. The broker sends basic.return
	// before the publish confirm, so a publisher that drains it after its confirm sees its own return.
	returns <-chan amqp.Return

	pubMu sync.Mutex // serialises use of pub, which is not safe for concurrent use

	retMu    sync.Mutex
	returned map[string]int // message ids drained from returns but not yet claimed by their publisher
}

// New returns a Client that is not connected yet.
func New(cfg Config, topo Topology, log *slog.Logger) (*Client, error) {
	if cfg.URL == "" {
		return nil, errors.New("mq: URL is required")
	}
	if cfg.Prefetch <= 0 {
		cfg.Prefetch = DefaultPrefetch
	}
	if cfg.MinBackoff <= 0 {
		cfg.MinBackoff = DefaultMinBackoff
	}
	if cfg.MaxBackoff < cfg.MinBackoff {
		cfg.MaxBackoff = max(DefaultMaxBackoff, cfg.MinBackoff)
	}
	return &Client{cfg: cfg, topo: topo, log: log, ready: make(chan struct{}), returned: map[string]int{}}, nil
}

// Run keeps the connection up until ctx ends: it dials, declares the topology, opens the confirm-mode publish
// channel, and starts again with backoff whenever the connection or that channel closes.
func (c *Client) Run(ctx context.Context) {
	backoff := c.cfg.MinBackoff
	for ctx.Err() == nil {
		conn, closed, err := c.connect()
		if err != nil {
			c.log.Warn("rabbitmq connect failed", slog.String("error", err.Error()), slog.Duration("retry_in", backoff))
			if !sleep(ctx, jitter(backoff)) {
				break
			}
			backoff = min(backoff*2, c.cfg.MaxBackoff)
			continue
		}
		backoff = c.cfg.MinBackoff
		c.log.Info("rabbitmq connected")
		select {
		case <-ctx.Done():
		case amqpErr := <-closed:
			reason := "closed"
			if amqpErr != nil {
				reason = amqpErr.Error()
			}
			c.log.Warn("rabbitmq connection lost", slog.String("reason", reason))
		}
		c.drop(conn)
	}
	c.drop(nil)
}

// connect dials and prepares the connection. The returned channel fires when the connection or the publish
// channel closes.
func (c *Client) connect() (*amqp.Connection, <-chan *amqp.Error, error) {
	conn, err := amqp.DialConfig(c.cfg.URL, amqp.Config{Heartbeat: 10 * time.Second, Locale: "en_US"})
	if err != nil {
		return nil, nil, fmt.Errorf("dial: %w", redact(err))
	}
	fail := func(step string, err error) (*amqp.Connection, <-chan *amqp.Error, error) {
		if closeErr := conn.Close(); closeErr != nil {
			c.log.Debug("close half-open rabbitmq connection", slog.String("error", closeErr.Error()))
		}
		return nil, nil, fmt.Errorf("%s: %w", step, err)
	}
	if err := c.declare(conn); err != nil {
		return fail("declare topology", err)
	}
	pub, err := conn.Channel()
	if err != nil {
		return fail("open publish channel", err)
	}
	if err := pub.Confirm(false); err != nil {
		return fail("enable publisher confirms", err)
	}
	// Buffered: the channel's dispatcher blocks on a full buffer. Only mandatory publishes are returned, and each
	// publisher drains after its confirm, so it holds at most one entry per publish in flight.
	returns := pub.NotifyReturn(make(chan amqp.Return, 256))

	closed := make(chan *amqp.Error, 1)
	connClosed := conn.NotifyClose(make(chan *amqp.Error, 1))
	pubClosed := pub.NotifyClose(make(chan *amqp.Error, 1))
	go func() {
		select {
		case e := <-connClosed:
			closed <- e
		case e := <-pubClosed:
			closed <- e
		}
	}()

	// Returns drained from the previous channel belong to publishes that already failed; forget them so a later
	// copy with the same message id is not mistaken for unroutable.
	c.retMu.Lock()
	clear(c.returned)
	c.retMu.Unlock()
	c.mu.Lock()
	c.conn, c.pub, c.returns = conn, pub, returns
	close(c.ready)
	c.mu.Unlock()
	return conn, closed, nil
}

func (c *Client) declare(conn *amqp.Connection) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	if err := c.topo.declare(ch); err != nil {
		return err
	}
	return ch.Close()
}

// drop closes and forgets the current connection, but only if it is expected (nil: whatever is current), so a
// caller holding a stale connection can never drop a newer one.
func (c *Client) drop(expected *amqp.Connection) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.conn == nil || (expected != nil && c.conn != expected) {
		return
	}
	if err := c.conn.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		c.log.Debug("close rabbitmq connection", slog.String("error", err.Error()))
	}
	c.conn, c.pub, c.returns = nil, nil, nil
	c.ready = make(chan struct{})
}

// Connected reports whether the client holds an open connection and publish channel.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn != nil && !c.conn.IsClosed() && !c.pub.IsClosed()
}

// wait returns the live connection and publish channel, waiting for Run to (re)connect until ctx ends.
func (c *Client) wait(ctx context.Context) (*amqp.Connection, *amqp.Channel, error) {
	for {
		c.mu.Lock()
		conn, pub, ready := c.conn, c.pub, c.ready
		c.mu.Unlock()
		if conn != nil && !conn.IsClosed() && !pub.IsClosed() {
			return conn, pub, nil
		}
		if conn != nil {
			// Closed, but Run has not seen the notification yet: drop it now so nobody uses a dead channel.
			c.drop(conn)
			continue
		}
		select {
		case <-ctx.Done():
			return nil, nil, fmt.Errorf("mq: not connected: %w", ctx.Err())
		case <-ready:
		}
	}
}

// Publish sends env to the configured exchange with routingKey and waits for the broker's confirm.
func (c *Client) Publish(ctx context.Context, routingKey string, env Envelope) error {
	body, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("mq: encode envelope: %w", err)
	}
	return c.PublishMessage(ctx, c.cfg.Exchange, routingKey, Message{ID: env.ID, Type: env.Type, Body: body})
}

// PublishMessage sends m to exchange with routingKey as a persistent message and waits until the broker
// confirms it. It returns ErrNotConfirmed if the broker nacks it or the channel closes first. A message nobody
// is bound to is confirmed and dropped by the broker.
func (c *Client) PublishMessage(ctx context.Context, exchange, routingKey string, m Message) error {
	if m.ID == "" || m.Type == "" {
		return ErrInvalidMessage
	}
	_, pub, err := c.wait(ctx)
	if err != nil {
		return err
	}
	msg := amqp.Publishing{
		ContentType:  "application/json",
		DeliveryMode: amqp.Persistent,
		MessageId:    m.ID,
		Type:         m.Type,
		Timestamp:    time.Now().UTC(),
		Body:         m.Body,
		Expiration:   m.Expiration,
	}
	if len(m.Headers) > 0 {
		msg.Headers = amqp.Table(m.Headers)
	}
	c.mu.Lock()
	returns := c.returns
	c.mu.Unlock()
	c.pubMu.Lock()
	confirm, err := pub.PublishWithDeferredConfirmWithContext(ctx, exchange, routingKey, m.Mandatory, false, msg)
	c.pubMu.Unlock()
	if err != nil {
		return fmt.Errorf("mq: publish: %w", err)
	}
	acked, err := confirm.WaitContext(ctx)
	if err != nil {
		return fmt.Errorf("mq: wait for confirm: %w", err)
	}
	if !acked {
		return ErrNotConfirmed
	}
	if m.Mandatory && c.claimReturn(returns, m.ID) {
		return ErrUnroutable
	}
	return nil
}

// claimReturn reports whether the broker returned a message with id, draining returns into c.returned first.
func (c *Client) claimReturn(returns <-chan amqp.Return, id string) bool {
	c.retMu.Lock()
	defer c.retMu.Unlock()
	for drained := false; !drained && returns != nil; {
		select {
		case r := <-returns:
			c.returned[r.MessageId]++
		default:
			drained = true
		}
	}
	if c.returned[id] == 0 {
		return false
	}
	if c.returned[id]--; c.returned[id] == 0 {
		delete(c.returned, id)
	}
	return true
}

// sleep waits for d or until ctx ends; it reports whether the full delay passed.
func sleep(ctx context.Context, d time.Duration) bool {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}

// jitter spreads reconnects of many processes: a uniform delay in [d/2, d].
func jitter(d time.Duration) time.Duration {
	half := int64(d / 2)
	if half <= 0 {
		return d
	}
	n, err := rand.Int(rand.Reader, big.NewInt(half+1))
	if err != nil {
		return d
	}
	return time.Duration(half + n.Int64())
}

// redact keeps the AMQP URL, which carries credentials, out of errors that get logged.
func redact(err error) error {
	var amqpErr *amqp.Error
	if errors.As(err, &amqpErr) {
		return fmt.Errorf("amqp error %d: %s", amqpErr.Code, amqpErr.Reason)
	}
	if strings.Contains(err.Error(), "://") {
		return errors.New("invalid AMQP URL")
	}
	return err // network errors name host:port only
}
