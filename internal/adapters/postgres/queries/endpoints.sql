-- name: CreateEndpoint :one
INSERT INTO endpoints (
    id, tenant_id, url, description, event_types,
    signing_secret_enc, rate_limit_rps, rate_limit_burst,
    max_concurrency, timeout_ms, max_attempts, enabled,
    created_at, updated_at
)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $13)
RETURNING
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at;

-- name: GetEndpointByID :one
SELECT
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at
FROM endpoints
WHERE id = $1 AND tenant_id = $2;

-- name: ListEndpointsFirstPage :many
SELECT
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at
FROM endpoints
WHERE tenant_id = $1
ORDER BY id DESC
LIMIT $2;

-- name: ListEndpointsAfterCursor :many
SELECT
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at
FROM endpoints
WHERE tenant_id = $1 AND id < $2
ORDER BY id DESC
LIMIT $3;

-- name: UpdateEndpoint :one
UPDATE endpoints
SET
    url              = $3,
    description      = $4,
    event_types      = $5,
    rate_limit_rps   = $6,
    rate_limit_burst = $7,
    max_concurrency  = $8,
    timeout_ms       = $9,
    max_attempts     = $10,
    enabled          = $11,
    updated_at       = $12
WHERE id = $1 AND tenant_id = $2
RETURNING
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at;

-- name: DeleteEndpoint :execrows
DELETE FROM endpoints
WHERE id = $1 AND tenant_id = $2;

-- name: RotateEndpointSecret :one
UPDATE endpoints
SET
    previous_secret_enc        = signing_secret_enc,
    previous_secret_expires_at = $3,
    signing_secret_enc         = $4,
    updated_at                 = $5
WHERE id = $1 AND tenant_id = $2
RETURNING
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at;

-- name: FindSubscribedEndpoints :many
SELECT
    id, tenant_id, url, description, event_types,
    signing_secret_enc, previous_secret_enc, previous_secret_expires_at,
    rate_limit_rps, rate_limit_burst, max_concurrency, timeout_ms, max_attempts,
    enabled, created_at, updated_at
FROM endpoints
WHERE tenant_id = $1
  AND enabled = TRUE
  AND event_types && $2::TEXT[]
ORDER BY id ASC;
