package messaging

import (
	"testing"
	"time"
)

func TestTopologyGivesEveryWorkQueueItsOwnDeadLetterQueue(t *testing.T) {
	topo := Topology(DefaultRetryDelays)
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
		if len(q.Bindings) != 2 || q.Bindings[0].Exchange != ExchangeOrders || q.Bindings[0].Key != RoutingKeyOrderPaid ||
			q.Bindings[1].Exchange != ExchangeOrders || q.Bindings[1].Key != "requeue."+name {
			t.Fatalf("%s bindings %+v, want %s and requeue.%s on %s", name, q.Bindings, RoutingKeyOrderPaid, name, ExchangeOrders)
		}
	}
}

// W4-06 (decision C2): each delay queue dead-letters back to its own work queue only, after at most the delay plus
// the largest jitter.
func TestTopologyDeclaresADelayQueuePerQueueAndDelay(t *testing.T) {
	delays := []time.Duration{250 * time.Millisecond, 5 * time.Second, 2 * time.Minute}
	topo := Topology(delays)
	byName := map[string]map[string]any{}
	for _, q := range topo.Queues {
		byName[q.Name] = q.Args
		if len(q.Bindings) == 0 && q.Args["x-message-ttl"] == nil {
			t.Fatalf("queue %s has neither bindings nor a TTL", q.Name)
		}
	}
	if want := len(ConsumerQueues()) * (2 + len(delays)); len(topo.Queues) != want {
		t.Fatalf("%d queues, want %d", len(topo.Queues), want)
	}
	for _, q := range ConsumerQueues() {
		for _, d := range delays {
			args, ok := byName[RetryQueue(q, d)]
			if !ok {
				t.Fatalf("delay queue %s missing", RetryQueue(q, d))
			}
			if args["x-message-ttl"] != (d+d/5).Milliseconds() || args["x-dead-letter-exchange"] != ExchangeOrders ||
				args["x-dead-letter-routing-key"] != "requeue."+q {
				t.Fatalf("%s args %v", RetryQueue(q, d), args)
			}
		}
	}
	if got := RetryQueue(QueueOrderPaidTicket, 30*time.Second); got != "order.paid.ticket.retry.30s" {
		t.Fatalf("RetryQueue = %s", got)
	}
}

func TestFormatDelay(t *testing.T) {
	for d, want := range map[time.Duration]string{
		250 * time.Millisecond: "250ms", 5 * time.Second: "5s", 90 * time.Second: "90s", 2 * time.Minute: "2m",
		time.Hour: "1h", 1500 * time.Millisecond: "1500ms",
	} {
		if got := FormatDelay(d); got != want {
			t.Errorf("FormatDelay(%s) = %s, want %s", d, got, want)
		}
	}
}

func TestRetryPolicyAndQueueNames(t *testing.T) {
	p := RetryPolicy(DefaultRetryDelays)
	if p.MaxAttempts() != 4 || p.RetryQueue(QueueOrderPaidTicket, time.Minute*2) != "order.paid.ticket.retry.2m" ||
		p.DeadLetterQueue(QueueOrderPaidTicket) != "order.paid.ticket.dlq" {
		t.Fatalf("policy %+v", p)
	}
	if !IsConsumerQueue(QueueOrderPaidReport) || IsConsumerQueue("order.paid.report.dlq") || IsConsumerQueue("") {
		t.Fatal("IsConsumerQueue")
	}
}
