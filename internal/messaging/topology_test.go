package messaging

import "testing"

func TestTopologyGivesEveryWorkQueueItsOwnDeadLetterQueue(t *testing.T) {
	topo := Topology()
	queues := map[string]int{}
	for i, q := range topo.Queues {
		queues[q.Name] = i
	}
	for _, name := range ConsumerQueues() {
		i, ok := queues[name]
		if !ok {
			t.Fatalf("work queue %s not declared", name)
		}
		q := topo.Queues[i]
		if q.Args["x-dead-letter-exchange"] != ExchangeDeadLetter || q.Args["x-dead-letter-routing-key"] != name {
			t.Fatalf("%s dead-letters to %v/%v", name, q.Args["x-dead-letter-exchange"], q.Args["x-dead-letter-routing-key"])
		}
		j, ok := queues[DeadLetterQueue(name)]
		if !ok {
			t.Fatalf("DLQ for %s not declared", name)
		}
		dlq := topo.Queues[j]
		if len(dlq.Bindings) != 1 || dlq.Bindings[0].Exchange != ExchangeDeadLetter || dlq.Bindings[0].Key != name {
			t.Fatalf("DLQ %s bindings %+v", dlq.Name, dlq.Bindings)
		}
	}
	for _, name := range []string{QueueOrderPaidConfirm, QueueOrderPaidTicket, QueueOrderPaidReport} {
		q := topo.Queues[queues[name]]
		if len(q.Bindings) != 1 || q.Bindings[0].Exchange != ExchangeOrders || q.Bindings[0].Key != RoutingKeyOrderPaid {
			t.Fatalf("%s bindings %+v, want %s on %s", name, q.Bindings, RoutingKeyOrderPaid, ExchangeOrders)
		}
	}
}
