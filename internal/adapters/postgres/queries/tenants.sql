-- name: CreateTenant :one
INSERT INTO tenants (id, name, api_key_prefix, api_key_hash, enabled, created_at, updated_at)
VALUES ($1, $2, $3, $4, $5, $6, $6)
RETURNING id, name, api_key_prefix, api_key_hash, enabled, created_at, updated_at;

-- name: GetTenantByAPIKeyPrefix :one
SELECT id, name, api_key_prefix, api_key_hash, enabled, created_at, updated_at
FROM tenants
WHERE api_key_prefix = $1;
