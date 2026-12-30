-- name: InsertEventIfAbsent :one
INSERT INTO events (id, tenant_id, idempotency_key, payload_hash, event_type, payload, created_at)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
RETURNING id, tenant_id, idempotency_key, payload_hash, event_type, payload, created_at;

-- name: GetEventByIdempotencyKey :one
SELECT id, tenant_id, idempotency_key, payload_hash, event_type, payload, created_at
FROM events
WHERE tenant_id = $1 AND idempotency_key = $2;
