package logger

import (
	"context"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/buildinfo"
)

type ctxKey int

const (
	keyTraceID ctxKey = iota + 1
	keySpanID
	keyRequestID
	keyEventID
	keyDeliveryID
	keyEndpointID
)

func WithTraceID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, keyTraceID, id)
}

func WithSpanID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, keySpanID, id)
}

func WithRequestID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, keyRequestID, id)
}

func WithEventID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, keyEventID, id)
}

func WithDeliveryID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, keyDeliveryID, id)
}

func WithEndpointID(ctx context.Context, id string) context.Context {
	return context.WithValue(ctx, keyEndpointID, id)
}

// Options controls logger formatting, output destination, and static service metadata.
type Options struct {
	Service string
	Env     string
	Level   string
	Writer  io.Writer
}

// New builds a structured slog.Logger wrapped in ContextHandler.
// Production/staging environments emit Loki-ready JSON; dev emits human-readable text.
func New(opts Options) *slog.Logger {
	w := opts.Writer
	if w == nil {
		w = os.Stdout
	}

	handlerOpts := &slog.HandlerOptions{
		Level: parseLevel(opts.Level),
	}

	var base slog.Handler
	if strings.EqualFold(opts.Env, "dev") {
		base = slog.NewTextHandler(w, handlerOpts)
	} else {
		base = slog.NewJSONHandler(w, handlerOpts)
	}

	info := buildinfo.Get(opts.Service)
	wrapped := &ContextHandler{next: base}

	return slog.New(wrapped).With(
		slog.String("service", info.Service),
		slog.String("env", opts.Env),
		slog.String("version", info.Version),
		slog.String("commit", info.GitCommit),
	)
}

func parseLevel(raw string) slog.Level {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "debug":
		return slog.LevelDebug
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	default:
		return slog.LevelInfo
	}
}

// ContextHandler enriches every log record with correlation IDs found in ctx.
type ContextHandler struct {
	next slog.Handler
}

func (h *ContextHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h *ContextHandler) Handle(ctx context.Context, r slog.Record) error {
	if ctx == nil {
		return h.next.Handle(ctx, r)
	}

	cloned := r.Clone()
	appendIfPresent(ctx, &cloned, keyTraceID, "trace_id")
	appendIfPresent(ctx, &cloned, keySpanID, "span_id")
	appendIfPresent(ctx, &cloned, keyRequestID, "request_id")
	appendIfPresent(ctx, &cloned, keyEventID, "event_id")
	appendIfPresent(ctx, &cloned, keyDeliveryID, "delivery_id")
	appendIfPresent(ctx, &cloned, keyEndpointID, "endpoint_id")

	return h.next.Handle(ctx, cloned)
}

func (h *ContextHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &ContextHandler{next: h.next.WithAttrs(attrs)}
}

func (h *ContextHandler) WithGroup(name string) slog.Handler {
	return &ContextHandler{next: h.next.WithGroup(name)}
}

func appendIfPresent(ctx context.Context, r *slog.Record, key ctxKey, field string) {
	if v, ok := ctx.Value(key).(string); ok && v != "" {
		r.AddAttrs(slog.String(field, v))
	}
}
