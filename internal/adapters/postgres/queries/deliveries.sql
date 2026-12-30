-- name: InsertDeliveriesBatch :exec
INSERT INTO deliveries (
    id, tenant_id, event_id, endpoint_id, status,
    scheduled_at, expires_at, trace_context, created_at, updated_at
)
SELECT
    unnest(sqlc.arg(ids)::UUID[]),
    unnest(sqlc.arg(tenant_ids)::UUID[]),
    unnest(sqlc.arg(event_ids)::UUID[]),
    unnest(sqlc.arg(endpoint_ids)::UUID[]),
    'pending'::delivery_status,
    unnest(sqlc.arg(scheduled_ats)::TIMESTAMPTZ[]),
    unnest(sqlc.arg(expires_ats)::TIMESTAMPTZ[]),
    unnest(sqlc.arg(trace_contexts)::TEXT[]),
    unnest(sqlc.arg(created_ats)::TIMESTAMPTZ[]),
    unnest(sqlc.arg(updated_ats)::TIMESTAMPTZ[]);

-- name: GetDeliveryByID :one
SELECT
    id, tenant_id, event_id, endpoint_id, status,
    attempt_count, deferral_count, scheduled_at, expires_at,
    last_status_code, last_error, trace_context,
    created_at, updated_at, completed_at
FROM deliveries
WHERE id = $1 AND tenant_id = $2;

-- name: ListDLQFirstPage :many
SELECT
    id, tenant_id, event_id, endpoint_id, status,
    attempt_count, deferral_count, scheduled_at, expires_at,
    last_status_code, last_error, trace_context,
    created_at, updated_at, completed_at
FROM deliveries
WHERE tenant_id = $1
  AND status = 'dlq'
  AND (sqlc.narg(endpoint_id)::UUID IS NULL OR endpoint_id = sqlc.narg(endpoint_id)::UUID)
ORDER BY id DESC
LIMIT $2;

-- name: ListDLQAfterCursor :many
SELECT
    id, tenant_id, event_id, endpoint_id, status,
    attempt_count, deferral_count, scheduled_at, expires_at,
    last_status_code, last_error, trace_context,
    created_at, updated_at, completed_at
FROM deliveries
WHERE tenant_id = $1
  AND status = 'dlq'
  AND (sqlc.narg(endpoint_id)::UUID IS NULL OR endpoint_id = sqlc.narg(endpoint_id)::UUID)
  AND id < $2
ORDER BY id DESC
LIMIT $3;

-- name: ReplayDeliveryAtomic :one
UPDATE deliveries
SET
    status           = 'pending',
    attempt_count    = 0,
    deferral_count   = 0,
    scheduled_at     = $3,
    expires_at       = $4,
    last_status_code = NULL,
    last_error       = NULL,
    completed_at     = NULL,
    updated_at       = $3
WHERE id = $1
  AND tenant_id = $2
  AND status = 'dlq'
RETURNING id, endpoint_id, event_id, trace_context;

-- name: ReplayDLQBatchAtomic :many
WITH locked AS (
    SELECT src.id
    FROM deliveries src
    WHERE src.tenant_id = sqlc.arg(tenant_id)
      AND src.status = 'dlq'
      AND (sqlc.narg(endpoint_id)::UUID IS NULL OR src.endpoint_id = sqlc.narg(endpoint_id)::UUID)
    ORDER BY src.id ASC
    LIMIT sqlc.arg(batch_limit)
    FOR UPDATE SKIP LOCKED
)
UPDATE deliveries d
SET
    status           = 'pending',
    attempt_count    = 0,
    deferral_count   = 0,
    scheduled_at     = sqlc.arg(now_ts),
    expires_at       = sqlc.arg(expires_at),
    last_status_code = NULL,
    last_error       = NULL,
    completed_at     = NULL,
    updated_at       = sqlc.arg(now_ts)
FROM locked
WHERE d.id = locked.id
RETURNING d.id, d.endpoint_id, d.event_id, d.trace_context;

-- name: ListDeliveryAttempts :many
SELECT
    id, delivery_id, tenant_id, endpoint_id, attempt_number,
    http_status_code, latency_ms, response_snippet, error_message, created_at
FROM delivery_attempts
WHERE delivery_id = $1 AND tenant_id = $2
ORDER BY created_at DESC
LIMIT $3;
