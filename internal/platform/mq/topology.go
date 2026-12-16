package mq

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

// Exchange is a durable exchange.
type Exchange struct {
	Name string
	// Kind is "topic", "direct", "fanout" or "headers".
	Kind string
}

// Binding routes messages with Key from Exchange to a queue.
type Binding struct {
	Exchange string
	Key      string
}

// Queue is a durable queue with its arguments (e.g. x-dead-letter-exchange, x-message-ttl) and bindings.
type Queue struct {
	Name     string
	Args     map[string]any
	Bindings []Binding
}

// Topology is declared on every (re)connect. Declarations are idempotent; declaring an existing queue with
// different arguments fails, so arguments must not change for an existing queue name.
type Topology struct {
	Exchanges []Exchange
	Queues    []Queue
}

func (t Topology) declare(ch *amqp.Channel) error {
	for _, ex := range t.Exchanges {
		if err := ch.ExchangeDeclare(ex.Name, ex.Kind, true, false, false, false, nil); err != nil {
			return fmt.Errorf("exchange %s: %w", ex.Name, err)
		}
	}
	for _, q := range t.Queues {
		var args amqp.Table
		if len(q.Args) > 0 {
			args = amqp.Table(q.Args)
		}
		if _, err := ch.QueueDeclare(q.Name, true, false, false, false, args); err != nil {
			return fmt.Errorf("queue %s: %w", q.Name, err)
		}
		for _, b := range q.Bindings {
			if err := ch.QueueBind(q.Name, b.Key, b.Exchange, false, nil); err != nil {
				return fmt.Errorf("bind %s to %s (%s): %w", q.Name, b.Exchange, b.Key, err)
			}
		}
	}
	return nil
}
