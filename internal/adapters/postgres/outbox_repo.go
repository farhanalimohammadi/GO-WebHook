package postgres

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres/gen"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// OutboxRepo implements ports.OutboxRepository over PostgreSQL.
type OutboxRepo struct {
	pool *pgxpool.Pool
}

func NewOutboxRepo(pool *pgxpool.Pool) *OutboxRepo {
	return &OutboxRepo{pool: pool}
}

func (r *OutboxRepo) CreateBatch(ctx context.Context, msgs []domain.OutboxMessage) error {
	if len(msgs) == 0 {
		return nil
	}

	n := len(msgs)
	params := gen.InsertOutboxBatchParams{
		DeliveryIds:   make([]uuid.UUID, 0, n),
		EndpointIds:   make([]uuid.UUID, 0, n),
		EventIds:      make([]uuid.UUID, 0, n),
		TraceContexts: make([]string, 0, n),
		CreatedAts:    make([]time.Time, 0, n),
	}

	for _, m := range msgs {
		dID, err := parseUUID(m.DeliveryID.String(), "delivery_id")
		if err != nil {
			return err
		}
		epID, err := parseUUID(m.EndpointID.String(), "endpoint_id")
		if err != nil {
			return err
		}
		eID, err := parseUUID(m.EventID.String(), "event_id")
		if err != nil {
			return err
		}

		params.DeliveryIds = append(params.DeliveryIds, dID)
		params.EndpointIds = append(params.EndpointIds, epID)
		params.EventIds = append(params.EventIds, eID)
		params.TraceContexts = append(params.TraceContexts, m.TraceContext)
		params.CreatedAts = append(params.CreatedAts, m.CreatedAt)
	}

	if err := querierFor(ctx, r.pool).InsertOutboxBatch(ctx, params); err != nil {
		return mapPGError(err, "outbox message error")
	}
	return nil
}

// ClaimBatch locks up to limit outbox rows via CTE FOR UPDATE SKIP LOCKED (never locking events)
// and returns them joined with their event payload for publishing onto Redis Streams.
func (r *OutboxRepo) ClaimBatch(ctx context.Context, limit int) ([]domain.OutboxBatchItem, error) {
	rows, err := querierFor(ctx, r.pool).ClaimOutboxBatch(ctx, clampInt32(limit))
	if err != nil {
		return nil, mapPGError(err, "claim outbox batch failed")
	}

	out := make([]domain.OutboxBatchItem, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.OutboxBatchItem{
			OutboxID:     row.ID,
			DeliveryID:   domain.DeliveryID(row.DeliveryID.String()),
			TenantID:     domain.TenantID(row.TenantID.String()),
			EndpointID:   domain.EndpointID(row.EndpointID.String()),
			EventID:      domain.EventID(row.EventID.String()),
			EventType:    row.EventType,
			Payload:      row.Payload,
			TraceContext: row.TraceContext,
			CreatedAt:    row.CreatedAt,
		})
	}
	return out, nil
}

// DeleteByIDs deletes published outbox rows by their monotonic BIGINT IDs inside the active transaction.
func (r *OutboxRepo) DeleteByIDs(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	if err := querierFor(ctx, r.pool).DeleteOutboxByIDs(ctx, ids); err != nil {
		return mapPGError(err, "delete outbox rows failed")
	}
	return nil
}
