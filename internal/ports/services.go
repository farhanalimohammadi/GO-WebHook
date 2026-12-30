package ports

import (
	"context"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// Clock supplies UTC timestamps for deterministic business logic testing.
type Clock interface {
	Now() time.Time
}

// IDGenerator produces time-ordered unique identifiers (UUIDv7 in production).
type IDGenerator interface {
	New() (string, error)
}

// SecretCipher encrypts and decrypts endpoint signing secrets at rest.
type SecretCipher interface {
	Encrypt(plaintext []byte) ([]byte, error)
	Decrypt(ciphertext []byte) ([]byte, error)
}

// CachedEvent stores committed idempotency lookup results in Layer-1 Redis cache.
type CachedEvent struct {
	EventID     domain.EventID
	PayloadHash []byte
}

// IdempotencyCache provides sub-millisecond post-commit repeat detection.
// Implementations must return (zero, false, nil) on cache miss.
type IdempotencyCache interface {
	Get(ctx context.Context, tenantID domain.TenantID, key string) (CachedEvent, bool, error)
	Set(ctx context.Context, tenantID domain.TenantID, key string, value CachedEvent, ttl time.Duration) error
}

// ConfigInvalidator notifies workers via Pub/Sub whenever an endpoint configuration changes.
type ConfigInvalidator interface {
	InvalidateEndpoint(ctx context.Context, endpointID domain.EndpointID) error
}
