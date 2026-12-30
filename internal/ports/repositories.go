package ports

import (
	"context"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// TxManager executes a function inside an ACID database transaction without leaking driver types into app.
type TxManager interface {
	WithinTx(ctx context.Context, fn func(ctx context.Context) error) error
}

// TenantRepository persists and authenticates multi-tenant accounts.
type TenantRepository interface {
	Create(ctx context.Context, tenant domain.Tenant) (domain.Tenant, error)
	GetByAPIKeyPrefix(ctx context.Context, prefix string) (domain.Tenant, error)
}

// EndpointRepository manages customer webhook endpoints and event subscriptions.
type EndpointRepository interface {
	Create(ctx context.Context, ep domain.Endpoint) (domain.Endpoint, error)
	GetByID(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID) (domain.Endpoint, error)
	List(ctx context.Context, tenantID domain.TenantID, cursor *domain.EndpointID, limit int) ([]domain.Endpoint, error)
	Update(ctx context.Context, ep domain.Endpoint) (domain.Endpoint, error)
	Delete(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID) error
	RotateSecret(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID, newSecretEnc []byte, prevExpiresAt, now time.Time) (domain.Endpoint, error)
	FindSubscribed(ctx context.Context, tenantID domain.TenantID, patterns []string) ([]domain.Endpoint, error)
}

// EventRepository stores immutable events and enforces Layer-2 database idempotency.
type EventRepository interface {
	// InsertIfAbsent inserts the event and returns (event, true, nil) if created,
	// or (zero, false, nil) if (tenant_id, idempotency_key) already exists.
	InsertIfAbsent(ctx context.Context, event domain.Event) (domain.Event, bool, error)
	GetByIdempotencyKey(ctx context.Context, tenantID domain.TenantID, key string) (domain.Event, error)
}

// DeliveryRepository manages authoritative delivery state, DLQ listing, atomic replays, and attempt history.
type DeliveryRepository interface {
	CreateBatch(ctx context.Context, deliveries []domain.Delivery) error
	GetByID(ctx context.Context, tenantID domain.TenantID, id domain.DeliveryID) (domain.Delivery, error)
	ListDLQ(ctx context.Context, tenantID domain.TenantID, endpointID *domain.EndpointID, cursor *domain.DeliveryID, limit int) ([]domain.Delivery, error)
	ReplayOneAtomic(ctx context.Context, tenantID domain.TenantID, id domain.DeliveryID, now, expiresAt time.Time) (domain.ReplayedDelivery, bool, error)
	ReplayBatchAtomic(ctx context.Context, tenantID domain.TenantID, endpointID *domain.EndpointID, limit int, now, expiresAt time.Time) ([]domain.ReplayedDelivery, error)
	ListAttempts(ctx context.Context, tenantID domain.TenantID, deliveryID domain.DeliveryID, limit int) ([]domain.DeliveryAttempt, error)
}

// OutboxRepository writes transactional outbox messages for cmd/relay.
type OutboxRepository interface {
	CreateBatch(ctx context.Context, msgs []domain.OutboxMessage) error
}

// OutboxRelayRepository claims and deletes outbox rows inside cmd/relay transactions.
type OutboxRelayRepository interface {
	ClaimBatch(ctx context.Context, limit int) ([]domain.OutboxBatchItem, error)
	DeleteByIDs(ctx context.Context, ids []int64) error
}
