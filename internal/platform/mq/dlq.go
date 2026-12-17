package mq

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	amqp "github.com/rabbitmq/amqp091-go"
)

// Peek returns up to limit messages from the head of queue without removing them, and how many messages the
// queue holds. It takes them unacknowledged on a channel of its own and closes it, which puts them back in
// place. Consumers of queue may receive them in the meantime, so use it on queues nobody consumes, such as
// dead-letter queues.
func (c *Client) Peek(ctx context.Context, queue string, limit int) ([]Delivery, int, error) {
	ch, err := c.channel(ctx)
	if err != nil {
		return nil, 0, err
	}
	defer c.closeChannel(ch, queue) // requeues everything taken below
	q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
	if err != nil {
		return nil, 0, fmt.Errorf("mq: inspect queue %s: %w", queue, redact(err))
	}
	out := make([]Delivery, 0, min(limit, q.Messages))
	for len(out) < limit {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		d, ok, err := ch.Get(queue, false)
		if err != nil {
			return nil, 0, fmt.Errorf("mq: get from %s: %w", queue, redact(err))
		}
		if !ok {
			break
		}
		out = append(out, deliveryOf(d))
	}
	return out, q.Messages, nil
}

// QueueDepths returns how many ready messages each queue holds (W5-03 dashboard). It only declares the queues
// passively: no message is taken or moved. A queue that does not exist is an error.
func (c *Client) QueueDepths(ctx context.Context, queues ...string) (map[string]int, error) {
	ch, err := c.channel(ctx)
	if err != nil {
		return nil, err
	}
	defer c.closeChannel(ch, "queue depths")
	out := make(map[string]int, len(queues))
	for _, queue := range queues {
		q, err := ch.QueueDeclarePassive(queue, true, false, false, false, nil)
		if err != nil {
			return nil, fmt.Errorf("mq: inspect queue %s: %w", queue, redact(err))
		}
		out[queue] = q.Messages
	}
	return out, nil
}

// ReplayResult reports one Replay run.
type ReplayResult struct {
	ID       string // HeaderReplayID of every message this run moved
	Replayed int
	// Remaining is how many messages the source queue held when the run ended.
	Remaining int
}

// Replay moves up to limit messages from the head of from to exchange with routingKey (W4-06). Each copy keeps
// its message id, type and body, so idempotent consumers recognise work that already happened; its retry count
// starts again at 0, HeaderReplayCount goes up by one, and HeaderReplayID names this run. A message is
// acknowledged in from only after the broker confirms its copy, so a crash in between leaves it in both places
// rather than in neither. A message that already carries this run's id (it failed again and came back while
// the run was going) ends the run, so one run never replays the same message twice.
func (c *Client) Replay(ctx context.Context, from, exchange, routingKey string, limit int) (ReplayResult, error) {
	res := ReplayResult{ID: uuid.NewString()}
	ch, err := c.channel(ctx)
	if err != nil {
		return res, err
	}
	defer c.closeChannel(ch, from)
	for res.Replayed < limit {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		d, ok, err := ch.Get(from, false)
		if err != nil {
			return res, fmt.Errorf("mq: get from %s: %w", from, redact(err))
		}
		if !ok {
			break
		}
		if HeaderString(d.Headers, HeaderReplayID) == res.ID {
			if err := d.Nack(false, true); err != nil {
				return res, fmt.Errorf("mq: return message to %s: %w", from, redact(err))
			}
			break
		}
		headers := carryHeaders(d.Headers, HeaderRetryCount, HeaderDeadLetterReason)
		headers[HeaderReplayCount] = int64(ReplayCount(d.Headers) + 1)
		headers[HeaderReplayedAt] = time.Now().UTC().Format(time.RFC3339Nano)
		headers[HeaderReplayID] = res.ID
		msg := Message{ID: d.MessageId, Type: d.Type, Body: d.Body, Headers: headers, Mandatory: true}
		if err := c.PublishMessage(ctx, exchange, routingKey, msg); err != nil {
			// Leave the message where it was; closing the channel would requeue it too.
			return res, errors.Join(fmt.Errorf("mq: replay %s: %w", d.MessageId, err), d.Nack(false, true))
		}
		if err := d.Ack(false); err != nil {
			// The copy is out; the broker will requeue the original. Consumers deduplicate by message id.
			return res, fmt.Errorf("mq: acknowledge replayed %s: %w", d.MessageId, redact(err))
		}
		res.Replayed++
	}
	q, err := ch.QueueDeclarePassive(from, true, false, false, false, nil)
	if err != nil {
		return res, fmt.Errorf("mq: inspect queue %s: %w", from, redact(err))
	}
	res.Remaining = q.Messages
	return res, nil
}

// channel opens a short-lived channel on the current connection, waiting for one until ctx ends.
func (c *Client) channel(ctx context.Context) (*amqp.Channel, error) {
	conn, _, err := c.wait(ctx)
	if err != nil {
		return nil, err
	}
	ch, err := conn.Channel()
	if err != nil {
		return nil, fmt.Errorf("mq: open channel: %w", redact(err))
	}
	return ch, nil
}

func (c *Client) closeChannel(ch *amqp.Channel, queue string) {
	if err := ch.Close(); err != nil && !errors.Is(err, amqp.ErrClosed) {
		c.log.Debug("close channel", slog.String("queue", queue), slog.String("error", err.Error()))
	}
}

func deliveryOf(d amqp.Delivery) Delivery {
	return Delivery{
		MessageID: d.MessageId, Type: d.Type, RoutingKey: d.RoutingKey, Body: d.Body,
		Headers: map[string]any(d.Headers), Redelivered: d.Redelivered,
	}
}
