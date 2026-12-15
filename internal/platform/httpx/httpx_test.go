package httpx

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestReadJSON(t *testing.T) {
	type payload struct {
		Name string `json:"name"`
	}

	t.Run("accepts valid json", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"concert"}`))
		rec := httptest.NewRecorder()

		var got payload
		if err := ReadJSON(rec, req, &got); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got.Name != "concert" {
			t.Fatalf("expected concert, got %q", got.Name)
		}
	})

	t.Run("rejects unknown fields", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"concert","extra":true}`))
		rec := httptest.NewRecorder()

		var got payload
		err := ReadJSON(rec, req, &got)
		if err == nil || !strings.Contains(err.Error(), "unknown field") {
			t.Fatalf("expected unknown field error, got %v", err)
		}
	})

	t.Run("rejects oversized body", func(t *testing.T) {
		big := `{"name":"` + strings.Repeat("a", 256) + `"}`
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(big))
		rec := httptest.NewRecorder()

		var got payload
		err := ReadJSONWithLimit(rec, req, &got, 64)
		if !errors.Is(err, ErrBodyTooLarge) {
			t.Fatalf("expected ErrBodyTooLarge, got %v", err)
		}
	})

	t.Run("rejects trailing json object", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(`{"name":"a"}{"name":"b"}`))
		rec := httptest.NewRecorder()

		var got payload
		if err := ReadJSON(rec, req, &got); err == nil {
			t.Fatal("expected error for trailing JSON")
		}
	})
}

func TestWriteError(t *testing.T) {
	rec := httptest.NewRecorder()
	WriteError(rec, nil, http.StatusUnprocessableEntity, "VALIDATION_ERROR", "invalid payload", map[string]string{"name": "required"})

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422, got %d", rec.Code)
	}
	var env ErrorEnvelope
	if err := json.NewDecoder(rec.Body).Decode(&env); err != nil {
		t.Fatalf("decode error envelope: %v", err)
	}
	if env.Error.Code != "VALIDATION_ERROR" || env.Error.Details["name"] != "required" {
		t.Fatalf("unexpected error envelope: %+v", env)
	}
}
