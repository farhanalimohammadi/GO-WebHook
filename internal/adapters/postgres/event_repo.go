package postgres

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres/gen"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// EventRepo implements ports.EventRepository over PostgreSQL.
type EventRepo struct {
	pool *pgxpool.Pool
}

func NewEventRepo(pool *pgxpool.Pool) *EventRepo {
	return &EventRepo{pool: pool}
}

func (r *EventRepo) InsertIfAbsent(ctx context.Context, event domain.Event) (domain.Event, bool, error) {
	evUUID, err := parseUUID(event.ID.String(), "event_id")
	if err != nil {
		return domain.Event{}, false, err
	}
	tUUID, err := parseUUID(event.TenantID.String(), "tenant_id")
	if err != nil {
		return domain.Event{}, false, err
	}

	row, err := querierFor(ctx, r.pool).InsertEventIfAbsent(ctx, gen.InsertEventIfAbsentParams{
		ID:             evUUID,
		TenantID:       tUUID,
		IdempotencyKey: event.IdempotencyKey,
		PayloadHash:    event.PayloadHash,
		EventType:      event.EventType,
		Payload:        event.Payload,
		CreatedAt:      event.CreatedAt,
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Event{}, false, nil
		}
		return domain.Event{}, false, mapPGError(err, "event not found")
	}
	return toDomainEvent(row), true, nil
}

func (r *EventRepo) GetByIdempotencyKey(ctx context.Context, tenantID domain.TenantID, key string) (domain.Event, error) {
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return domain.Event{}, err
	}

	row, err := querierFor(ctx, r.pool).GetEventByIdempotencyKey(ctx, gen.GetEventByIdempotencyKeyParams{
		TenantID:       tUUID,
		IdempotencyKey: key,
	})
	if err != nil {
		return domain.Event{}, mapPGError(err, "event not found")
	}
	return toDomainEvent(row), nil
}

func toDomainEvent(row gen.Event) domain.Event {
	return domain.Event{
		ID:             domain.EventID(row.ID.String()),
		TenantID:       domain.TenantID(row.TenantID.String()),
		IdempotencyKey: row.IdempotencyKey,
		PayloadHash:    row.PayloadHash,
		EventType:      row.EventType,
		Payload:        row.Payload,
		CreatedAt:      row.CreatedAt,
	}
}
