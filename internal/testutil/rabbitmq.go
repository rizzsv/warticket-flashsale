//go:build integration || e2e

package testutil

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strconv"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	tcrabbitmq "github.com/testcontainers/testcontainers-go/modules/rabbitmq"
	"github.com/testcontainers/testcontainers-go/wait"
)

// RabbitMQImage is pinned to match deploy/docker-compose.dev.yml.
const RabbitMQImage = "rabbitmq:3.13.7-management-alpine"

// rabbitMQStartup bounds broker boot. The module default (60 s) is too short when the whole integration suite
// starts containers in parallel; an idle machine boots the broker in about 10 s.
const rabbitMQStartup = 4 * time.Minute

// RabbitMQEnv owns a Testcontainers RabbitMQ broker. Its AMQP port is bound to a fixed host port, so URL stays
// valid across Restart and clients can reconnect to the same address.
type RabbitMQEnv struct {
	Container *tcrabbitmq.RabbitMQContainer
	URL       string
}

// StartRabbitMQ starts a pinned RabbitMQ broker.
func StartRabbitMQ(ctx context.Context) (*RabbitMQEnv, error) {
	port, err := freePort()
	if err != nil {
		return nil, err
	}
	ctr, err := tcrabbitmq.Run(ctx, RabbitMQImage,
		testcontainers.WithWaitStrategyAndDeadline(rabbitMQStartup,
			wait.ForLog(".*Server startup complete.*").AsRegexp().WithStartupTimeout(rabbitMQStartup)),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort(tcrabbitmq.DefaultAMQPPort): {{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: strconv.Itoa(port)}},
			}
		}),
	)
	if err != nil {
		if ctr != nil {
			err = errors.Join(err, testcontainers.TerminateContainer(ctr))
		}
		return nil, fmt.Errorf("start rabbitmq container: %w", err)
	}
	return &RabbitMQEnv{
		Container: ctr,
		URL:       fmt.Sprintf("amqp://%s:%s@127.0.0.1:%d/", ctr.AdminUsername, ctr.AdminPassword, port),
	}, nil
}

// Stop stops the broker without removing it (durable queues and persistent messages survive).
func (r *RabbitMQEnv) Stop(ctx context.Context) error {
	timeout := 10 * time.Second
	if err := r.Container.Stop(ctx, &timeout); err != nil {
		return fmt.Errorf("stop rabbitmq: %w", err)
	}
	return nil
}

// Start starts a stopped broker again on the same host port and waits until it is ready.
func (r *RabbitMQEnv) Start(ctx context.Context) error {
	if err := r.Container.Start(ctx); err != nil {
		return fmt.Errorf("start rabbitmq: %w", err)
	}
	return nil
}

// Close terminates the broker container.
func (r *RabbitMQEnv) Close(_ context.Context) error {
	if r == nil || r.Container == nil {
		return nil
	}
	if err := testcontainers.TerminateContainer(r.Container); err != nil {
		return fmt.Errorf("terminate rabbitmq container: %w", err)
	}
	return nil
}

// freePort asks the kernel for an unused TCP port on the loopback interface.
func freePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, fmt.Errorf("find free port: %w", err)
	}
	addr, ok := l.Addr().(*net.TCPAddr)
	if err := l.Close(); err != nil {
		return 0, fmt.Errorf("release free port: %w", err)
	}
	if !ok {
		return 0, fmt.Errorf("find free port: unexpected address %s", l.Addr())
	}
	return addr.Port, nil
}
