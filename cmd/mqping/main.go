// Command mqping publishes one diagnostics message to RabbitMQ and waits for the broker's confirm. The worker
// consumes it from the diagnostics.ping queue and logs "diagnostics ping consumed" with the same message id, which
// checks the whole path: connection, topology, publisher confirms and consumer (W4-01). Run with `make mq-ping`.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"time"

	"github.com/google/uuid"

	"github.com/rizzsv/warticket-flashsale/internal/app"
	"github.com/rizzsv/warticket-flashsale/internal/messaging"
	"github.com/rizzsv/warticket-flashsale/internal/platform/config"
	"github.com/rizzsv/warticket-flashsale/internal/platform/mq"
)

const timeout = 15 * time.Second

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "mqping: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	client, err := app.NewMQClient(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	defer func() {
		cancel()
		<-done
	}()

	payload, err := json.Marshal(map[string]string{"source": "mqping"})
	if err != nil {
		return err
	}
	env := mq.Envelope{ID: uuid.NewString(), Type: messaging.RoutingKeyDiagnosticsPing, OccurredAt: time.Now().UTC(), Payload: payload}
	if err := client.Publish(ctx, messaging.RoutingKeyDiagnosticsPing, env); err != nil {
		return err
	}
	fmt.Printf("published and confirmed %s (exchange %q, routing key %q, queue %q)\n",
		env.ID, messaging.ExchangeOrders, messaging.RoutingKeyDiagnosticsPing, messaging.QueueDiagnosticsPing)
	return nil
}
