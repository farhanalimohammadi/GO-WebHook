package config_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
)

func TestSecretNeverLeaks(t *testing.T) {
	t.Parallel()

	const raw = "super-secret-db-password-999"
	s := config.Secret(raw)

	if s.Value() != raw {
		t.Fatalf("Value() mismatch: got %q", s.Value())
	}

	// fmt verbs & String()
	for _, formatted := range []string{
		s.String(),
		fmt.Sprintf("%v", s),
		fmt.Sprintf("%#v", s),
	} {
		if strings.Contains(formatted, raw) {
			t.Fatalf("fmt leaked raw secret: %q", formatted)
		}
		if formatted != "[REDACTED]" {
			t.Fatalf("expected [REDACTED], got %q", formatted)
		}
	}

	// slog output
	var logBuf bytes.Buffer
	l := slog.New(slog.NewJSONHandler(&logBuf, nil))
	l.Info("checking secret", slog.Any("dsn", s))
	if strings.Contains(logBuf.String(), raw) {
		t.Fatalf("slog leaked raw secret: %s", logBuf.String())
	}
	if !strings.Contains(logBuf.String(), "[REDACTED]") {
		t.Fatalf("expected [REDACTED] in slog output: %s", logBuf.String())
	}

	// JSON marshaling
	b, err := json.Marshal(struct {
		DSN config.Secret `json:"dsn"`
	}{DSN: s})
	if err != nil {
		t.Fatalf("json.Marshal failed: %v", err)
	}
	if strings.Contains(string(b), raw) {
		t.Fatalf("json.Marshal leaked raw secret: %s", string(b))
	}

	// Text marshaling
	tb, err := s.MarshalText()
	if err != nil {
		t.Fatalf("MarshalText failed: %v", err)
	}
	if string(tb) != "[REDACTED]" {
		t.Fatalf("MarshalText expected [REDACTED], got %q", string(tb))
	}
}

func TestConfigFailFastAggregatedValidation(t *testing.T) {
	t.Parallel()

	_, err := config.LoadFromMap[config.APIConfig](map[string]string{
		"APP_ENV":                "invalid-env",
		"LOG_LEVEL":              "verbose",
		"SHUTDOWN_TIMEOUT":       "-5s",
		"POSTGRES_MAX_CONNS":     "5",
		"POSTGRES_MIN_CONNS":     "10",
		"REDIS_DB":               "99",
		"SIGNING_MASTER_KEY_HEX": "not-valid-hex",
	})
	if err == nil {
		t.Fatal("expected aggregated validation error, got nil")
	}

	msg := err.Error()
	for _, want := range []string{
		"APP_ENV",
		"LOG_LEVEL",
		"SHUTDOWN_TIMEOUT",
		"POSTGRES_MIN_CONNS",
		"REDIS_DB",
		"SIGNING_MASTER_KEY_HEX",
	} {
		if !strings.Contains(msg, want) {
			t.Errorf("expected aggregated error to mention %q, got:\n%s", want, msg)
		}
	}
}

func TestConfigLoadDefaultsValid(t *testing.T) {
	t.Parallel()

	if _, err := config.LoadFromMap[config.APIConfig](map[string]string{}); err != nil {
		t.Fatalf("APIConfig defaults should be valid: %v", err)
	}
	if _, err := config.LoadFromMap[config.RelayConfig](map[string]string{}); err != nil {
		t.Fatalf("RelayConfig defaults should be valid: %v", err)
	}
	if _, err := config.LoadFromMap[config.WorkerConfig](map[string]string{}); err != nil {
		t.Fatalf("WorkerConfig defaults should be valid: %v", err)
	}
	if _, err := config.LoadFromMap[config.SchedulerConfig](map[string]string{}); err != nil {
		t.Fatalf("SchedulerConfig defaults should be valid: %v", err)
	}
}
