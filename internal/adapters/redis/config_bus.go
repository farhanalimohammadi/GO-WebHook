package redis

import (
	"context"
	"fmt"

	goredis "github.com/redis/go-redis/v9"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// ConfigInvalidationChannel is the Redis Pub/Sub channel used to notify workers of endpoint mutations.
const ConfigInvalidationChannel = "webhook:config:invalidate"

// ConfigBus publishes endpoint invalidation events over Redis Pub/Sub.
type ConfigBus struct {
	client *goredis.Client
}

func NewConfigBus(client *goredis.Client) *ConfigBus {
	return &ConfigBus{client: client}
}

func (b *ConfigBus) InvalidateEndpoint(ctx context.Context, endpointID domain.EndpointID) error {
	if err := b.client.Publish(ctx, ConfigInvalidationChannel, endpointID.String()).Err(); err != nil {
		return fmt.Errorf("publish endpoint invalidation: %w", err)
	}
	return nil
}
