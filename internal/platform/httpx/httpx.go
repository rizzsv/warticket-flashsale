// Package httpx provides shared HTTP JSON encoding, strict decoding, and error response helpers.
package httpx

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strings"
)

const defaultMaxBodyBytes int64 = 1 << 20 // 1 MiB

// ErrBodyTooLarge indicates the request body exceeded the allowed byte limit.
var ErrBodyTooLarge = errors.New("request body too large")

// ErrorBody is the standard API error payload inside ErrorEnvelope.
type ErrorBody struct {
	Code    string            `json:"code"`
	Message string            `json:"message"`
	Details map[string]string `json:"details,omitempty"`
}

// ErrorEnvelope wraps all API error responses in a consistent JSON shape.
type ErrorEnvelope struct {
	Error ErrorBody `json:"error"`
}

// WriteJSON writes payload as JSON with the given HTTP status code.
func WriteJSON(w http.ResponseWriter, log *slog.Logger, status int, payload any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	if err := json.NewEncoder(w).Encode(payload); err != nil && log != nil {
		log.Error("encode json response", slog.String("error", err.Error()))
	}
}

// WriteError writes a standardized JSON error response without exposing internal details.
func WriteError(w http.ResponseWriter, log *slog.Logger, status int, code, message string, details ...map[string]string) {
	body := ErrorBody{
		Code:    code,
		Message: message,
	}
	if len(details) > 0 && len(details[0]) > 0 {
		body.Details = details[0]
	}
	WriteJSON(w, log, status, ErrorEnvelope{Error: body})
}

// ReadJSON decodes a single JSON object from r.Body, rejecting unknown fields,
// trailing tokens, and payloads larger than defaultMaxBodyBytes.
func ReadJSON(w http.ResponseWriter, r *http.Request, dst any) error {
	return ReadJSONWithLimit(w, r, dst, defaultMaxBodyBytes)
}

// ReadJSONWithLimit decodes a single JSON object from r.Body bounded by maxBytes.
func ReadJSONWithLimit(w http.ResponseWriter, r *http.Request, dst any, maxBytes int64) error {
	if r.Body == nil {
		return errors.New("request body is empty")
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)

	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()

	if err := dec.Decode(dst); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return ErrBodyTooLarge
		}
		if errors.Is(err, io.EOF) {
			return errors.New("request body must not be empty")
		}
		var syntaxErr *json.SyntaxError
		if errors.As(err, &syntaxErr) {
			return fmt.Errorf("malformed JSON at position %d", syntaxErr.Offset)
		}
		var unmarshalTypeErr *json.UnmarshalTypeError
		if errors.As(err, &unmarshalTypeErr) {
			return fmt.Errorf("invalid type for field %q", unmarshalTypeErr.Field)
		}
		if strings.HasPrefix(err.Error(), "json: unknown field ") {
			return fmt.Errorf("unknown field %s", strings.TrimPrefix(err.Error(), "json: unknown field "))
		}
		return errors.New("invalid JSON request body")
	}

	// Reject trailing data after the first JSON value.
	var trailing struct{}
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("request body must contain a single JSON object")
	}

	return nil
}
