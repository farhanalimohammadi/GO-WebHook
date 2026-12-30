package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres/gen"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// DeliveryRepo implements ports.DeliveryRepository over PostgreSQL.
type DeliveryRepo struct {
	pool *pgxpool.Pool
}

func NewDeliveryRepo(pool *pgxpool.Pool) *DeliveryRepo {
	return &DeliveryRepo{pool: pool}
}

func (r *DeliveryRepo) CreateBatch(ctx context.Context, deliveries []domain.Delivery) error {
	if len(deliveries) == 0 {
		return nil
	}

	n := len(deliveries)
	params := gen.InsertDeliveriesBatchParams{
		Ids:           make([]uuid.UUID, 0, n),
		TenantIds:     make([]uuid.UUID, 0, n),
		EventIds:      make([]uuid.UUID, 0, n),
		EndpointIds:   make([]uuid.UUID, 0, n),
		ScheduledAts:  make([]time.Time, 0, n),
		ExpiresAts:    make([]time.Time, 0, n),
		TraceContexts: make([]string, 0, n),
		CreatedAts:    make([]time.Time, 0, n),
		UpdatedAts:    make([]time.Time, 0, n),
	}

	for _, d := range deliveries {
		id, err := parseUUID(d.ID.String(), "delivery_id")
		if err != nil {
			return err
		}
		tID, err := parseUUID(d.TenantID.String(), "tenant_id")
		if err != nil {
			return err
		}
		eID, err := parseUUID(d.EventID.String(), "event_id")
		if err != nil {
			return err
		}
		epID, err := parseUUID(d.EndpointID.String(), "endpoint_id")
		if err != nil {
			return err
		}

		params.Ids = append(params.Ids, id)
		params.TenantIds = append(params.TenantIds, tID)
		params.EventIds = append(params.EventIds, eID)
		params.EndpointIds = append(params.EndpointIds, epID)
		params.ScheduledAts = append(params.ScheduledAts, d.ScheduledAt)
		params.ExpiresAts = append(params.ExpiresAts, d.ExpiresAt)
		params.TraceContexts = append(params.TraceContexts, d.TraceContext)
		params.CreatedAts = append(params.CreatedAts, d.CreatedAt)
		params.UpdatedAts = append(params.UpdatedAts, d.UpdatedAt)
	}

	if err := querierFor(ctx, r.pool).InsertDeliveriesBatch(ctx, params); err != nil {
		return mapPGError(err, "delivery not found")
	}
	return nil
}

func (r *DeliveryRepo) GetByID(ctx context.Context, tenantID domain.TenantID, id domain.DeliveryID) (domain.Delivery, error) {
	dUUID, err := parseUUID(id.String(), "delivery_id")
	if err != nil {
		return domain.Delivery{}, err
	}
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return domain.Delivery{}, err
	}

	row, err := querierFor(ctx, r.pool).GetDeliveryByID(ctx, gen.GetDeliveryByIDParams{
		ID:       dUUID,
		TenantID: tUUID,
	})
	if err != nil {
		return domain.Delivery{}, mapPGError(err, "delivery not found")
	}
	return toDomainDelivery(row), nil
}

func (r *DeliveryRepo) ListDLQ(ctx context.Context, tenantID domain.TenantID, endpointID *domain.EndpointID, cursor *domain.DeliveryID, limit int) ([]domain.Delivery, error) {
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return nil, err
	}
	epFilter, err := toNullableUUID(endpointID, "endpoint_id")
	if err != nil {
		return nil, err
	}

	q := querierFor(ctx, r.pool)
	var rows []gen.Delivery
	if cursor == nil || cursor.IsEmpty() {
		rows, err = q.ListDLQFirstPage(ctx, gen.ListDLQFirstPageParams{
			TenantID:   tUUID,
			Limit:      clampInt32(limit),
			EndpointID: epFilter,
		})
	} else {
		cUUID, parseErr := parseUUID(cursor.String(), "cursor")
		if parseErr != nil {
			return nil, parseErr
		}
		rows, err = q.ListDLQAfterCursor(ctx, gen.ListDLQAfterCursorParams{
			TenantID:   tUUID,
			ID:         cUUID,
			Limit:      clampInt32(limit),
			EndpointID: epFilter,
		})
	}
	if err != nil {
		return nil, mapPGError(err, "dlq deliveries not found")
	}

	out := make([]domain.Delivery, 0, len(rows))
	for _, row := range rows {
		out = append(out, toDomainDelivery(row))
	}
	return out, nil
}

func (r *DeliveryRepo) ReplayOneAtomic(ctx context.Context, tenantID domain.TenantID, id domain.DeliveryID, now, expiresAt time.Time) (domain.ReplayedDelivery, bool, error) {
	dUUID, err := parseUUID(id.String(), "delivery_id")
	if err != nil {
		return domain.ReplayedDelivery{}, false, err
	}
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return domain.ReplayedDelivery{}, false, err
	}

	row, err := querierFor(ctx, r.pool).ReplayDeliveryAtomic(ctx, gen.ReplayDeliveryAtomicParams{
		ID:          dUUID,
		TenantID:    tUUID,
		ScheduledAt: now.UTC(),
		ExpiresAt:   expiresAt.UTC(),
	})
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.ReplayedDelivery{}, false, nil
		}
		return domain.ReplayedDelivery{}, false, mapPGError(err, "delivery not found")
	}

	return domain.ReplayedDelivery{
		DeliveryID:   domain.DeliveryID(row.ID.String()),
		EndpointID:   domain.EndpointID(row.EndpointID.String()),
		EventID:      domain.EventID(row.EventID.String()),
		TraceContext: row.TraceContext,
	}, true, nil
}

func (r *DeliveryRepo) ReplayBatchAtomic(ctx context.Context, tenantID domain.TenantID, endpointID *domain.EndpointID, limit int, now, expiresAt time.Time) ([]domain.ReplayedDelivery, error) {
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return nil, err
	}
	epFilter, err := toNullableUUID(endpointID, "endpoint_id")
	if err != nil {
		return nil, err
	}

	rows, err := querierFor(ctx, r.pool).ReplayDLQBatchAtomic(ctx, gen.ReplayDLQBatchAtomicParams{
		TenantID:   tUUID,
		EndpointID: epFilter,
		BatchLimit: clampInt32(limit),
		NowTs:      now.UTC(),
		ExpiresAt:  expiresAt.UTC(),
	})
	if err != nil {
		return nil, mapPGError(err, "dlq deliveries not found")
	}

	out := make([]domain.ReplayedDelivery, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.ReplayedDelivery{
			DeliveryID:   domain.DeliveryID(row.ID.String()),
			EndpointID:   domain.EndpointID(row.EndpointID.String()),
			EventID:      domain.EventID(row.EventID.String()),
			TraceContext: row.TraceContext,
		})
	}
	return out, nil
}

func (r *DeliveryRepo) ListAttempts(ctx context.Context, tenantID domain.TenantID, deliveryID domain.DeliveryID, limit int) ([]domain.DeliveryAttempt, error) {
	dUUID, err := parseUUID(deliveryID.String(), "delivery_id")
	if err != nil {
		return nil, err
	}
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return nil, err
	}

	rows, err := querierFor(ctx, r.pool).ListDeliveryAttempts(ctx, gen.ListDeliveryAttemptsParams{
		DeliveryID: dUUID,
		TenantID:   tUUID,
		Limit:      clampInt32(limit),
	})
	if err != nil {
		return nil, mapPGError(err, "delivery attempts not found")
	}

	out := make([]domain.DeliveryAttempt, 0, len(rows))
	for _, row := range rows {
		out = append(out, domain.DeliveryAttempt{
			ID:              domain.AttemptID(row.ID.String()),
			DeliveryID:      domain.DeliveryID(row.DeliveryID.String()),
			TenantID:        domain.TenantID(row.TenantID.String()),
			EndpointID:      domain.EndpointID(row.EndpointID.String()),
			AttemptNumber:   int(row.AttemptNumber),
			HTTPStatusCode:  pgInt4ToPtr(row.HttpStatusCode),
			LatencyMS:       int(row.LatencyMs),
			ResponseSnippet: pgTextToPtr(row.ResponseSnippet),
			ErrorMessage:    pgTextToPtr(row.ErrorMessage),
			CreatedAt:       row.CreatedAt,
		})
	}
	return out, nil
}

func toDomainDelivery(row gen.Delivery) domain.Delivery {
	return domain.Delivery{
		ID:             domain.DeliveryID(row.ID.String()),
		TenantID:       domain.TenantID(row.TenantID.String()),
		EventID:        domain.EventID(row.EventID.String()),
		EndpointID:     domain.EndpointID(row.EndpointID.String()),
		Status:         domain.DeliveryStatus(row.Status),
		AttemptCount:   int(row.AttemptCount),
		DeferralCount:  int(row.DeferralCount),
		ScheduledAt:    row.ScheduledAt,
		ExpiresAt:      row.ExpiresAt,
		LastStatusCode: pgInt4ToPtr(row.LastStatusCode),
		LastError:      pgTextToPtr(row.LastError),
		TraceContext:   row.TraceContext,
		CreatedAt:      row.CreatedAt,
		UpdatedAt:      row.UpdatedAt,
		CompletedAt:    row.CompletedAt,
	}
}
