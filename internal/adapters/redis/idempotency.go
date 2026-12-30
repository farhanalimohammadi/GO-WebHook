package redis

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/ports"
)

// IdempotencyCache stores post-commit event_id and payload_hash in Redis for sub-millisecond dedup.
type IdempotencyCache struct {
	client *goredis.Client
}

func NewIdempotencyCache(client *goredis.Client) *IdempotencyCache {
	return &IdempotencyCache{client: client}
}

func (c *IdempotencyCache) Get(ctx context.Context, tenantID domain.TenantID, key string) (ports.CachedEvent, bool, error) {
	raw, err := c.client.Get(ctx, idempotencyKey(tenantID, key)).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return ports.CachedEvent{}, false, nil
		}
		return ports.CachedEvent{}, false, fmt.Errorf("redis get idempotency key: %w", err)
	}

	eventID, hashHex, ok := strings.Cut(raw, ":")
	if !ok || eventID == "" || hashHex == "" {
		return ports.CachedEvent{}, false, nil
	}
	hashBytes, err := hex.DecodeString(hashHex)
	if err != nil {
		return ports.CachedEvent{}, false, fmt.Errorf("decode cached payload hash: %w", err)
	}

	return ports.CachedEvent{
		EventID:     domain.EventID(eventID),
		PayloadHash: hashBytes,
	}, true, nil
}

func (c *IdempotencyCache) Set(ctx context.Context, tenantID domain.TenantID, key string, value ports.CachedEvent, ttl time.Duration) error {
	encoded := value.EventID.String() + ":" + hex.EncodeToString(value.PayloadHash)
	if err := c.client.Set(ctx, idempotencyKey(tenantID, key), encoded, ttl).Err(); err != nil {
		return fmt.Errorf("redis set idempotency key: %w", err)
	}
	return nil
}

func idempotencyKey(tenantID domain.TenantID, key string) string {
	return "idem:" + tenantID.String() + ":" + key
}
