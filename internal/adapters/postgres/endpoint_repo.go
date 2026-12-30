package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres/gen"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// EndpointRepo implements ports.EndpointRepository over PostgreSQL.
type EndpointRepo struct {
	pool *pgxpool.Pool
}

func NewEndpointRepo(pool *pgxpool.Pool) *EndpointRepo {
	return &EndpointRepo{pool: pool}
}

func (r *EndpointRepo) Create(ctx context.Context, ep domain.Endpoint) (domain.Endpoint, error) {
	id, err := parseUUID(ep.ID.String(), "endpoint_id")
	if err != nil {
		return domain.Endpoint{}, err
	}
	tenantID, err := parseUUID(ep.TenantID.String(), "tenant_id")
	if err != nil {
		return domain.Endpoint{}, err
	}

	row, err := querierFor(ctx, r.pool).CreateEndpoint(ctx, gen.CreateEndpointParams{
		ID:               id,
		TenantID:         tenantID,
		Url:              ep.URL,
		Description:      ep.Description,
		EventTypes:       ep.EventTypes,
		SigningSecretEnc: ep.SigningSecretEnc,
		RateLimitRps:     clampInt32(ep.RateLimitRPS),
		RateLimitBurst:   clampInt32(ep.RateLimitBurst),
		MaxConcurrency:   clampInt32(ep.MaxConcurrency),
		TimeoutMs:        clampInt32(ep.TimeoutMS),
		MaxAttempts:      clampInt32(ep.MaxAttempts),
		Enabled:          ep.Enabled,
		CreatedAt:        ep.CreatedAt,
	})
	if err != nil {
		return domain.Endpoint{}, mapPGError(err, "endpoint not found")
	}
	return toDomainEndpoint(row), nil
}

func (r *EndpointRepo) GetByID(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID) (domain.Endpoint, error) {
	epUUID, err := parseUUID(id.String(), "endpoint_id")
	if err != nil {
		return domain.Endpoint{}, err
	}
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return domain.Endpoint{}, err
	}

	row, err := querierFor(ctx, r.pool).GetEndpointByID(ctx, gen.GetEndpointByIDParams{
		ID:       epUUID,
		TenantID: tUUID,
	})
	if err != nil {
		return domain.Endpoint{}, mapPGError(err, "endpoint not found")
	}
	return toDomainEndpoint(row), nil
}

func (r *EndpointRepo) List(ctx context.Context, tenantID domain.TenantID, cursor *domain.EndpointID, limit int) ([]domain.Endpoint, error) {
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return nil, err
	}

	q := querierFor(ctx, r.pool)
	var rows []gen.Endpoint
	if cursor == nil || cursor.IsEmpty() {
		rows, err = q.ListEndpointsFirstPage(ctx, gen.ListEndpointsFirstPageParams{
			TenantID: tUUID,
			Limit:    clampInt32(limit),
		})
	} else {
		cursorUUID, parseErr := parseUUID(cursor.String(), "cursor")
		if parseErr != nil {
			return nil, parseErr
		}
		rows, err = q.ListEndpointsAfterCursor(ctx, gen.ListEndpointsAfterCursorParams{
			TenantID: tUUID,
			ID:       cursorUUID,
			Limit:    clampInt32(limit),
		})
	}
	if err != nil {
		return nil, mapPGError(err, "endpoints not found")
	}

	out := make([]domain.Endpoint, 0, len(rows))
	for _, row := range rows {
		out = append(out, toDomainEndpoint(row))
	}
	return out, nil
}

func (r *EndpointRepo) Update(ctx context.Context, ep domain.Endpoint) (domain.Endpoint, error) {
	epUUID, err := parseUUID(ep.ID.String(), "endpoint_id")
	if err != nil {
		return domain.Endpoint{}, err
	}
	tUUID, err := parseUUID(ep.TenantID.String(), "tenant_id")
	if err != nil {
		return domain.Endpoint{}, err
	}

	row, err := querierFor(ctx, r.pool).UpdateEndpoint(ctx, gen.UpdateEndpointParams{
		ID:             epUUID,
		TenantID:       tUUID,
		Url:            ep.URL,
		Description:    ep.Description,
		EventTypes:     ep.EventTypes,
		RateLimitRps:   clampInt32(ep.RateLimitRPS),
		RateLimitBurst: clampInt32(ep.RateLimitBurst),
		MaxConcurrency: clampInt32(ep.MaxConcurrency),
		TimeoutMs:      clampInt32(ep.TimeoutMS),
		MaxAttempts:    clampInt32(ep.MaxAttempts),
		Enabled:        ep.Enabled,
		UpdatedAt:      ep.UpdatedAt,
	})
	if err != nil {
		return domain.Endpoint{}, mapPGError(err, "endpoint not found")
	}
	return toDomainEndpoint(row), nil
}

func (r *EndpointRepo) Delete(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID) error {
	epUUID, err := parseUUID(id.String(), "endpoint_id")
	if err != nil {
		return err
	}
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return err
	}

	affected, err := querierFor(ctx, r.pool).DeleteEndpoint(ctx, gen.DeleteEndpointParams{
		ID:       epUUID,
		TenantID: tUUID,
	})
	if err != nil {
		return mapPGError(err, "endpoint not found")
	}
	if affected == 0 {
		return domain.NotFound("endpoint not found", nil)
	}
	return nil
}

func (r *EndpointRepo) RotateSecret(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID, newSecretEnc []byte, prevExpiresAt, now time.Time) (domain.Endpoint, error) {
	epUUID, err := parseUUID(id.String(), "endpoint_id")
	if err != nil {
		return domain.Endpoint{}, err
	}
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return domain.Endpoint{}, err
	}

	exp := prevExpiresAt.UTC()
	row, err := querierFor(ctx, r.pool).RotateEndpointSecret(ctx, gen.RotateEndpointSecretParams{
		ID:                      epUUID,
		TenantID:                tUUID,
		PreviousSecretExpiresAt: &exp,
		SigningSecretEnc:        newSecretEnc,
		UpdatedAt:               now.UTC(),
	})
	if err != nil {
		return domain.Endpoint{}, mapPGError(err, "endpoint not found")
	}
	return toDomainEndpoint(row), nil
}

func (r *EndpointRepo) FindSubscribed(ctx context.Context, tenantID domain.TenantID, patterns []string) ([]domain.Endpoint, error) {
	tUUID, err := parseUUID(tenantID.String(), "tenant_id")
	if err != nil {
		return nil, err
	}

	rows, err := querierFor(ctx, r.pool).FindSubscribedEndpoints(ctx, gen.FindSubscribedEndpointsParams{
		TenantID: tUUID,
		Column2:  patterns,
	})
	if err != nil {
		return nil, mapPGError(err, "endpoints not found")
	}

	out := make([]domain.Endpoint, 0, len(rows))
	for _, row := range rows {
		out = append(out, toDomainEndpoint(row))
	}
	return out, nil
}

func toDomainEndpoint(row gen.Endpoint) domain.Endpoint {
	return domain.Endpoint{
		ID:                      domain.EndpointID(row.ID.String()),
		TenantID:                domain.TenantID(row.TenantID.String()),
		URL:                     row.Url,
		Description:             row.Description,
		EventTypes:              row.EventTypes,
		SigningSecretEnc:        row.SigningSecretEnc,
		PreviousSecretEnc:       row.PreviousSecretEnc,
		PreviousSecretExpiresAt: row.PreviousSecretExpiresAt,
		RateLimitRPS:            int(row.RateLimitRps),
		RateLimitBurst:          int(row.RateLimitBurst),
		MaxConcurrency:          int(row.MaxConcurrency),
		TimeoutMS:               int(row.TimeoutMs),
		MaxAttempts:             int(row.MaxAttempts),
		Enabled:                 row.Enabled,
		CreatedAt:               row.CreatedAt,
		UpdatedAt:               row.UpdatedAt,
	}
}
