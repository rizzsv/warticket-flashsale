//go:build integration || e2e

package testutil

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/netip"
	"strconv"
	"time"

	"github.com/moby/moby/api/types/container"
	"github.com/moby/moby/api/types/network"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// MailpitImage is pinned to match deploy/docker-compose.dev.yml.
const MailpitImage = "axllent/mailpit:v1.35.1"

// MailpitEnv owns a Mailpit SMTP mock: SMTP on SMTPHost:SMTPPort, its HTTP API on APIURL. Both are bound to fixed
// host ports, so they stay valid across Stop and Start (W4-06: "Mailpit down" is a stopped container).
type MailpitEnv struct {
	Container *testcontainers.DockerContainer
	SMTPHost  string
	SMTPPort  int
	APIURL    string
}

// MailpitMessage is one entry of Mailpit's message list.
type MailpitMessage struct {
	ID          string `json:"ID"`
	MessageID   string `json:"MessageID"`
	Subject     string `json:"Subject"`
	Attachments int    `json:"Attachments"`
	To          []struct {
		Address string `json:"Address"`
	} `json:"To"`
}

// MailpitDetail is one message with its bodies and parts.
type MailpitDetail struct {
	MessageID string `json:"MessageID"`
	Subject   string `json:"Subject"`
	HTML      string `json:"HTML"`
	Text      string `json:"Text"`
	Inline    []struct {
		FileName    string `json:"FileName"`
		ContentType string `json:"ContentType"`
		ContentID   string `json:"ContentID"`
	} `json:"Inline"`
	Attachments []struct {
		FileName    string `json:"FileName"`
		ContentType string `json:"ContentType"`
	} `json:"Attachments"`
}

// StartMailpit starts a pinned Mailpit.
func StartMailpit(ctx context.Context) (*MailpitEnv, error) {
	smtpPort, err := freePort()
	if err != nil {
		return nil, err
	}
	apiPort, err := freePort()
	if err != nil {
		return nil, err
	}
	loopback := netip.MustParseAddr("127.0.0.1")
	ctr, err := testcontainers.Run(ctx, MailpitImage,
		testcontainers.WithExposedPorts("1025/tcp", "8025/tcp"),
		testcontainers.WithWaitStrategyAndDeadline(2*time.Minute,
			wait.ForHTTP("/readyz").WithPort("8025/tcp"), wait.ForListeningPort("1025/tcp")),
		testcontainers.WithHostConfigModifier(func(hc *container.HostConfig) {
			hc.PortBindings = network.PortMap{
				network.MustParsePort("1025/tcp"): {{HostIP: loopback, HostPort: strconv.Itoa(smtpPort)}},
				network.MustParsePort("8025/tcp"): {{HostIP: loopback, HostPort: strconv.Itoa(apiPort)}},
			}
		}),
	)
	if err != nil {
		if ctr != nil {
			err = errors.Join(err, testcontainers.TerminateContainer(ctr))
		}
		return nil, fmt.Errorf("start mailpit container: %w", err)
	}
	return &MailpitEnv{Container: ctr, SMTPHost: "127.0.0.1", SMTPPort: smtpPort,
		APIURL: fmt.Sprintf("http://127.0.0.1:%d", apiPort)}, nil
}

// Stop stops Mailpit without removing it: SMTP connections are refused until Start. Messages are kept in memory
// only, so they are gone after a restart.
func (m *MailpitEnv) Stop(ctx context.Context) error {
	timeout := 5 * time.Second
	if err := m.Container.Stop(ctx, &timeout); err != nil {
		return fmt.Errorf("stop mailpit: %w", err)
	}
	return nil
}

// Start starts a stopped Mailpit again on the same host ports and waits until it is ready.
func (m *MailpitEnv) Start(ctx context.Context) error {
	if err := m.Container.Start(ctx); err != nil {
		return fmt.Errorf("start mailpit: %w", err)
	}
	return nil
}

// Messages lists the received messages, newest first.
func (m *MailpitEnv) Messages(ctx context.Context) ([]MailpitMessage, error) {
	var out struct {
		Messages []MailpitMessage `json:"messages"`
	}
	if err := m.do(ctx, http.MethodGet, "/api/v1/messages?limit=500", &out); err != nil {
		return nil, err
	}
	return out.Messages, nil
}

// Message returns one message by its Mailpit ID.
func (m *MailpitEnv) Message(ctx context.Context, id string) (MailpitDetail, error) {
	var out MailpitDetail
	err := m.do(ctx, http.MethodGet, "/api/v1/message/"+id, &out)
	return out, err
}

// DeleteAll removes every message.
func (m *MailpitEnv) DeleteAll(ctx context.Context) error {
	return m.do(ctx, http.MethodDelete, "/api/v1/messages", nil)
}

func (m *MailpitEnv) do(ctx context.Context, method, path string, out any) (err error) {
	req, err := http.NewRequestWithContext(ctx, method, m.APIURL+path, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, resp.Body.Close()) }()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("mailpit %s %s: %s", method, path, resp.Status)
	}
	if out == nil {
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// Close terminates the container.
func (m *MailpitEnv) Close(_ context.Context) error {
	if m == nil || m.Container == nil {
		return nil
	}
	return testcontainers.TerminateContainer(m.Container)
}
