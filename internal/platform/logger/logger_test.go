package logger

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestNewWithWriter(t *testing.T) {
	t.Run("json format includes service and env", func(t *testing.T) {
		var buf bytes.Buffer
		log := NewWithWriter(&buf, "warticket-api", "prod", "info", "json")
		log.Info("server started", "port", 8080)

		var entry map[string]any
		if err := json.Unmarshal(buf.Bytes(), &entry); err != nil {
			t.Fatalf("expected valid json log, got error %v: %s", err, buf.String())
		}
		if entry["service"] != "warticket-api" {
			t.Errorf("expected service warticket-api, got %v", entry["service"])
		}
		if entry["env"] != "prod" {
			t.Errorf("expected env prod, got %v", entry["env"])
		}
		if entry["msg"] != "server started" {
			t.Errorf("expected msg 'server started', got %v", entry["msg"])
		}
	})

	t.Run("respects log level filtering", func(t *testing.T) {
		var buf bytes.Buffer
		log := NewWithWriter(&buf, "warticket-api", "dev", "warn", "text")
		log.Info("ignored info")
		if buf.Len() != 0 {
			t.Fatalf("expected info log to be suppressed at warn level, got %q", buf.String())
		}

		log.Warn("visible warning")
		if !strings.Contains(buf.String(), "visible warning") {
			t.Fatalf("expected warning log, got %q", buf.String())
		}
	})
}
