package logger_test

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/logger"
)

func TestContextHandlerInjectsCorrelationFieldsJSON(t *testing.T) {
	t.Parallel()

	var buf bytes.Buffer
	log := logger.New(logger.Options{
		Service: "webhook-worker",
		Env:     "prod",
		Level:   "info",
		Writer:  &buf,
	})

	ctx := context.Background()
	ctx = logger.WithTraceID(ctx, "4bf92f3577b34da6a3ce929d0e0e4736")
	ctx = logger.WithSpanID(ctx, "00f067aa0ba902b7")
	ctx = logger.WithRequestID(ctx, "req-123")
	ctx = logger.WithEventID(ctx, "evt-456")
	ctx = logger.WithDeliveryID(ctx, "dlv-789")
	ctx = logger.WithEndpointID(ctx, "ep-012")

	log.InfoContext(ctx, "delivering webhook")

	var record map[string]any
	if err := json.Unmarshal(buf.Bytes(), &record); err != nil {
		t.Fatalf("expected valid JSON log line, got %q: %v", buf.String(), err)
	}

	expected := map[string]string{
		"service":     "webhook-worker",
		"env":         "prod",
		"msg":         "delivering webhook",
		"trace_id":    "4bf92f3577b34da6a3ce929d0e0e4736",
		"span_id":     "00f067aa0ba902b7",
		"request_id":  "req-123",
		"event_id":    "evt-456",
		"delivery_id": "dlv-789",
		"endpoint_id": "ep-012",
	}
	for k, want := range expected {
		if got, ok := record[k].(string); !ok || got != want {
			t.Errorf("field %q: want %q, got %v", k, want, record[k])
		}
	}
}
