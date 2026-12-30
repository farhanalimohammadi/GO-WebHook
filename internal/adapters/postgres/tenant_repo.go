package postgres

import (
	"context"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres/gen"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// TenantRepo implements ports.TenantRepository over PostgreSQL.
type TenantRepo struct {
	pool *pgxpool.Pool
}

func NewTenantRepo(pool *pgxpool.Pool) *TenantRepo {
	return &TenantRepo{pool: pool}
}

func (r *TenantRepo) Create(ctx context.Context, tenant domain.Tenant) (domain.Tenant, error) {
	id, err := parseUUID(tenant.ID.String(), "tenant_id")
	if err != nil {
		return domain.Tenant{}, err
	}

	row, err := querierFor(ctx, r.pool).CreateTenant(ctx, gen.CreateTenantParams{
		ID:           id,
		Name:         tenant.Name,
		ApiKeyPrefix: tenant.APIKeyPrefix,
		ApiKeyHash:   tenant.APIKeyHash,
		Enabled:      tenant.Enabled,
		CreatedAt:    tenant.CreatedAt,
	})
	if err != nil {
		return domain.Tenant{}, mapPGError(err, "tenant not found")
	}
	return toDomainTenant(row), nil
}

func (r *TenantRepo) GetByAPIKeyPrefix(ctx context.Context, prefix string) (domain.Tenant, error) {
	row, err := querierFor(ctx, r.pool).GetTenantByAPIKeyPrefix(ctx, prefix)
	if err != nil {
		return domain.Tenant{}, mapPGError(err, "tenant not found")
	}
	return toDomainTenant(row), nil
}

func toDomainTenant(row gen.Tenant) domain.Tenant {
	return domain.Tenant{
		ID:           domain.TenantID(row.ID.String()),
		Name:         row.Name,
		APIKeyPrefix: row.ApiKeyPrefix,
		APIKeyHash:   row.ApiKeyHash,
		Enabled:      row.Enabled,
		CreatedAt:    row.CreatedAt,
		UpdatedAt:    row.UpdatedAt,
	}
}
