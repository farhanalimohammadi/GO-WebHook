package ports

import (
	"context"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// StreamProducer publishes delivery envelopes onto sharded Redis Streams.
type StreamProducer interface {
	EnsureGroups(ctx context.Context) error
	// PublishBatch pipelines all envelopes and returns a per-item error slice of the same length
	// so cmd/relay can commit succeeded IDs while leaving OOM/failed rows durable in PostgreSQL.
	PublishBatch(ctx context.Context, items []domain.StreamEnvelope) []error
}

// StreamConsumer reads, acknowledges, and recovers delivery envelopes across sharded Redis Streams.
type StreamConsumer interface {
	EnsureGroups(ctx context.Context) error
	ReadGroup(ctx context.Context, consumer string, perShardCount int64, block time.Duration) ([]domain.StreamMessage, error)
	AckAndDelete(ctx context.Context, shard int, msgIDs ...string) error
	ClaimStale(ctx context.Context, shard int, consumer string, minIdle time.Duration, count int64, maxReclaims int64) (domain.ClaimResult, error)
	PendingSummary(ctx context.Context) (int64, error)
}
