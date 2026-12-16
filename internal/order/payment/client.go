// Package payment is the API-side client for the payment gateway (the payment simulator in dev/test).
//
// Checkout calls CreateIntent only after its database transaction has committed, so a slow or failing
// gateway never holds a PostgreSQL row lock. Every call is bounded by the http.Client timeout and the
// caller's context.
package payment

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
)

const (
	// maxResponseBytes bounds how much of a gateway response is read.
	maxResponseBytes int64 = 64 << 10
	intentsPath            = "/intents"
)

// ErrUnavailable indicates the gateway could not be reached, timed out, or answered with an error.
// The order is already persisted; the caller may retry later.
var ErrUnavailable = errors.New("payment gateway unavailable")

// IntentRequest asks the gateway to create a payment intent for an order.
type IntentRequest struct {
	OrderID     uuid.UUID
	AmountIDR   int64
	CallbackURL string
}

// Intent is the gateway's answer: the payment reference the webhook will carry later.
type Intent struct {
	PaymentRef string
}

// Client creates payment intents.
type Client interface {
	CreateIntent(ctx context.Context, req IntentRequest) (Intent, error)
}

// HTTPClient implements Client over HTTP JSON. It never uses http.DefaultClient.
type HTTPClient struct {
	baseURL *url.URL
	http    *http.Client
}

// NewHTTPClient builds a client for the gateway at baseURL. timeout bounds each whole request
// (connect, write, wait, and read) and must be positive.
func NewHTTPClient(baseURL string, timeout time.Duration) (*HTTPClient, error) {
	if timeout <= 0 {
		return nil, errors.New("payment client timeout must be positive")
	}
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, fmt.Errorf("payment base url must be an absolute http(s) url, got %q", baseURL)
	}
	return &HTTPClient{
		baseURL: u,
		http: &http.Client{
			Timeout: timeout,
			// A gateway has no reason to redirect an API call; refusing keeps requests on the configured host.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

type createIntentBody struct {
	OrderID     string `json:"order_id"`
	Amount      int64  `json:"amount"`
	CallbackURL string `json:"callback_url"`
}

type createIntentResponse struct {
	PaymentRef string `json:"payment_ref"`
}

// CreateIntent calls POST {base}/intents. The order ID doubles as the gateway idempotency key, so a
// retried call for the same order returns the same payment reference.
func (c *HTTPClient) CreateIntent(ctx context.Context, req IntentRequest) (Intent, error) {
	payload, err := json.Marshal(createIntentBody{
		OrderID:     req.OrderID.String(),
		Amount:      req.AmountIDR,
		CallbackURL: req.CallbackURL,
	})
	if err != nil {
		return Intent{}, fmt.Errorf("encode intent request: %w", err)
	}

	endpoint := c.baseURL.JoinPath(intentsPath).String()
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return Intent{}, fmt.Errorf("build intent request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json")
	httpReq.Header.Set("Idempotency-Key", req.OrderID.String())

	resp, err := c.http.Do(httpReq)
	if err != nil {
		return Intent{}, fmt.Errorf("%w: %w", ErrUnavailable, err)
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if closeErr := resp.Body.Close(); closeErr != nil && readErr == nil {
		readErr = closeErr
	}
	if readErr != nil {
		return Intent{}, fmt.Errorf("%w: read response: %w", ErrUnavailable, readErr)
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return Intent{}, fmt.Errorf("%w: unexpected status %d", ErrUnavailable, resp.StatusCode)
	}

	var out createIntentResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return Intent{}, fmt.Errorf("%w: decode response: %w", ErrUnavailable, err)
	}
	ref := strings.TrimSpace(out.PaymentRef)
	if ref == "" || len(ref) > 128 {
		return Intent{}, fmt.Errorf("%w: invalid payment_ref in response", ErrUnavailable)
	}
	return Intent{PaymentRef: ref}, nil
}
