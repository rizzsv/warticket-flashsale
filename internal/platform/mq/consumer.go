package mq

import (
	"context"
	"errors"
	"log/slog"
	"time"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Delivery is one received message.
type Delivery struct {
	MessageID   string
	Type        string
	RoutingKey  string
	Body        []byte
	Headers     map[string]any
	Redelivered bool
}

// Handler processes one delivery. nil acknowledges it. An error retries it later or dead-letters it, as
// Config.Retry says; an error wrapping ErrPermanent is never retried. Without a retry policy an error rejects the
// delivery without requeue, so the broker dead-letters it to the queue's x-dead-letter-exchange.
type Handler func(ctx context.Context, d Delivery) error

// Consume delivers messages from queue to handler, one at a time, with manual acknowledgement and the
// configured prefetch, until ctx ends. It resubscribes after every reconnect. A message that is being handled
// when ctx ends is requeued instead of dead-lettered: shutdown is not a processing failure.
func (c *Client) Consume(ctx context.Context, queue string, handler Handler) {
	for ctx.Err() == nil {
		conn, _, err := c.wait(ctx)
		if err != nil {
			return
		}
		if err := c.consumeOnce(ctx, conn, queue, handler); err != nil {
			c.log.Warn("rabbitmq consumer stopped", slog.String("queue", queue), slog.String("error", err.Error()))
			if !sleep(ctx, jitter(c.cfg.MinBackoff)) {
				return
			}
		}
	}
}

func (c *Client) consumeOnce(ctx context.Context, conn *amqp.Connection, queue string, handler Handler) error {
	ch, err := conn.Channel()
	if err != nil {
		return err
	}
	defer func() {
		if err := ch.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
			c.log.Debug("close consumer channel", slog.String("queue", queue), slog.String("error", err.Error()))
		}
	}()
	if err := ch.Qos(c.cfg.Prefetch, 0, false); err != nil {
		return err
	}
	deliveries, err := ch.Consume(queue, "", false, false, false, false, nil)
	if err != nil {
		return err
	}
	c.log.Info("rabbitmq consumer started", slog.String("queue", queue), slog.Int("prefetch", c.cfg.Prefetch))
	for {
		select {
		case <-ctx.Done():
			return nil // closing the channel requeues every unacknowledged delivery
		case d, ok := <-deliveries:
			if !ok {
				return errors.New("delivery channel closed")
			}
			c.handle(ctx, queue, d, handler)
		}
	}
}

func (c *Client) handle(ctx context.Context, queue string, d amqp.Delivery, handler Handler) {
	start := time.Now()
	err := handler(ctx, deliveryOf(d))
	attrs := []any{slog.String("queue", queue), slog.String("message_id", d.MessageId), slog.Duration("took", time.Since(start))}
	var ackErr error
	switch {
	case err == nil:
		ackErr = d.Ack(false)
	case ctx.Err() != nil:
		ackErr = d.Nack(false, true)
		c.log.Info("message requeued on shutdown", attrs...)
	case c.cfg.Retry.enabled():
		ackErr = c.fail(ctx, queue, d, err, attrs)
	default:
		ackErr = d.Nack(false, false)
		c.log.Error("message rejected to the dead-letter exchange", append(attrs, slog.String("error", err.Error()))...)
	}
	if ackErr != nil {
		// The channel is gone; the broker redelivers the message on the next subscription.
		c.log.Warn("acknowledge failed", append(attrs, slog.String("error", ackErr.Error()))...)
	}
}
