// Package messaging names the RabbitMQ topology of the application (W4-01, W4-06, ADR-003) and builds it. The
// API and the worker declare it on every connect, so a fresh or restarted broker is set up without manual steps.
//
//	orders (topic) ──order.paid──▶ order.paid.confirm ─┐
//	                └─order.paid──▶ order.paid.ticket  ─┼─(reject)─▶ orders.dlx (direct) ──<queue>──▶ <queue>.dlq
//	                └─order.paid──▶ order.paid.report  ─┘
//	                └─diagnostics.ping──▶ diagnostics.ping (connectivity checks: make mq-ping)
//
// Retries (W4-06, docs/messaging.md § Retry & DLQ): a consumer whose handler fails publishes the message to
// <queue>.retry.<delay> (no consumers; per-message TTL). When the TTL ends the broker dead-letters it to orders
// with routing key requeue.<queue>, which is bound to <queue> only, so a ticket retry never reaches the confirm
// or report consumers. After the last delay, or on a permanent error, the consumer publishes it to <queue>.dlq.
package messaging

import (
	"fmt"
	"time"

	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

// Exchanges.
const (
	// ExchangeOrders receives every order event; routing key = event type (e.g. "order.paid").
	ExchangeOrders = "orders"
	// ExchangeDeadLetter receives rejected messages; routing key = the name of the queue they came from.
	ExchangeDeadLetter = "orders.dlx"
)

// Routing keys.
const (
	RoutingKeyOrderPaid       = "order.paid"
	RoutingKeyDiagnosticsPing = "diagnostics.ping"
)

// Queues.
const (
	QueueOrderPaidConfirm = "order.paid.confirm"
	QueueOrderPaidTicket  = "order.paid.ticket"
	QueueOrderPaidReport  = "order.paid.report"
	QueueDiagnosticsPing  = "diagnostics.ping"
)

// DefaultRetryDelays are the waits before retry 1, 2 and 3 (MQ_RETRY_DELAYS): a message is handled at most four
// times before it is dead-lettered.
var DefaultRetryDelays = []time.Duration{5 * time.Second, 30 * time.Second, 2 * time.Minute}

// DeadLetterQueue returns the DLQ that holds messages rejected from queue.
func DeadLetterQueue(queue string) string { return queue + ".dlq" }

// RetryQueue returns the delay queue of queue for delay, e.g. order.paid.ticket.retry.30s. The name carries the
// delay because a queue's arguments cannot change once declared.
func RetryQueue(queue string, delay time.Duration) string {
	return queue + ".retry." + FormatDelay(delay)
}

// RequeueRoutingKey is the routing key on ExchangeOrders that leads back to queue only.
func RequeueRoutingKey(queue string) string { return "requeue." + queue }

// FormatDelay writes delay in its largest whole unit: 2m, 30s, 250ms.
func FormatDelay(d time.Duration) string {
	switch {
	case d >= time.Hour && d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d >= time.Minute && d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d >= time.Second && d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	default:
		return fmt.Sprintf("%dms", d.Milliseconds())
	}
}

// IsConsumerQueue reports whether queue is one of ConsumerQueues.
func IsConsumerQueue(queue string) bool {
	_, ok := routingKeyOf[queue]
	return ok
}

// RetryPolicy is the consumer retry policy for delays, matching Topology(delays).
func RetryPolicy(delays []time.Duration) mq.RetryPolicy {
	return mq.RetryPolicy{Delays: delays, RetryQueue: RetryQueue, DeadLetterQueue: DeadLetterQueue}
}

// ConsumerQueues are the work queues with a dead-letter queue each.
func ConsumerQueues() []string {
	return []string{QueueOrderPaidConfirm, QueueOrderPaidTicket, QueueOrderPaidReport, QueueDiagnosticsPing}
}

// routingKeyOf is the routing key each work queue is bound to on ExchangeOrders.
var routingKeyOf = map[string]string{
	QueueOrderPaidConfirm: RoutingKeyOrderPaid,
	QueueOrderPaidTicket:  RoutingKeyOrderPaid,
	QueueOrderPaidReport:  RoutingKeyOrderPaid,
	QueueDiagnosticsPing:  RoutingKeyDiagnosticsPing,
}

// Topology returns the exchanges, queues and bindings to declare, with one delay queue per work queue and delay.
func Topology(delays []time.Duration) mq.Topology {
	t := mq.Topology{Exchanges: []mq.Exchange{
		{Name: ExchangeOrders, Kind: "topic"},
		{Name: ExchangeDeadLetter, Kind: "direct"},
	}}
	for _, q := range ConsumerQueues() {
		t.Queues = append(t.Queues,
			mq.Queue{
				Name: q,
				// Kept from W4-01: a delivery rejected without a retry policy, or whose retry copy could not be
				// published, still ends in the DLQ.
				Args: map[string]any{
					"x-dead-letter-exchange":    ExchangeDeadLetter,
					"x-dead-letter-routing-key": q,
				},
				Bindings: []mq.Binding{
					{Exchange: ExchangeOrders, Key: routingKeyOf[q]},
					{Exchange: ExchangeOrders, Key: RequeueRoutingKey(q)},
				},
			},
			mq.Queue{
				Name:     DeadLetterQueue(q),
				Bindings: []mq.Binding{{Exchange: ExchangeDeadLetter, Key: q}},
			},
		)
		for _, d := range delays {
			t.Queues = append(t.Queues, mq.Queue{
				Name: RetryQueue(q, d),
				Args: map[string]any{
					// Each message carries its own TTL (delay + jitter); this caps it.
					"x-message-ttl":             (d + mq.MaxJitter(d)).Milliseconds(),
					"x-dead-letter-exchange":    ExchangeOrders,
					"x-dead-letter-routing-key": RequeueRoutingKey(q),
				},
			})
		}
	}
	return t
}
