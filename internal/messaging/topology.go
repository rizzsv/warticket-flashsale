// Package messaging names the RabbitMQ topology of the application (W4-01, ADR-003) and builds it. The API and
// the worker declare it on every connect, so a fresh or restarted broker is set up without manual steps.
//
//	orders (topic) ──order.paid──▶ order.paid.confirm ─┐
//	                └─order.paid──▶ order.paid.ticket  ─┼─(reject)─▶ orders.dlx (direct) ──<queue>──▶ <queue>.dlq
//	                └─order.paid──▶ order.paid.report  ─┘
//	                └─diagnostics.ping──▶ diagnostics.ping (connectivity checks: make mq-ping)
package messaging

import "github.com/rizzsv/warticket-flashsale/internal/platform/mq"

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

// DeadLetterQueue returns the DLQ that holds messages rejected from queue.
func DeadLetterQueue(queue string) string { return queue + ".dlq" }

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

// Topology returns the exchanges, queues and bindings to declare.
func Topology() mq.Topology {
	t := mq.Topology{Exchanges: []mq.Exchange{
		{Name: ExchangeOrders, Kind: "topic"},
		{Name: ExchangeDeadLetter, Kind: "direct"},
	}}
	for _, q := range ConsumerQueues() {
		t.Queues = append(t.Queues,
			mq.Queue{
				Name: q,
				Args: map[string]any{
					"x-dead-letter-exchange":    ExchangeDeadLetter,
					"x-dead-letter-routing-key": q,
				},
				Bindings: []mq.Binding{{Exchange: ExchangeOrders, Key: routingKeyOf[q]}},
			},
			mq.Queue{
				Name:     DeadLetterQueue(q),
				Bindings: []mq.Binding{{Exchange: ExchangeDeadLetter, Key: q}},
			},
		)
	}
	return t
}
