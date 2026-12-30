-- name: InsertOutboxBatch :exec
INSERT INTO outbox_messages (delivery_id, endpoint_id, event_id, trace_context, created_at)
SELECT
    unnest(sqlc.arg(delivery_ids)::UUID[]),
    unnest(sqlc.arg(endpoint_ids)::UUID[]),
    unnest(sqlc.arg(event_ids)::UUID[]),
    unnest(sqlc.arg(trace_contexts)::TEXT[]),
    unnest(sqlc.arg(created_ats)::TIMESTAMPTZ[]);

-- name: ClaimOutboxBatch :many
WITH claimed AS (
    SELECT id, delivery_id, endpoint_id, event_id, trace_context, created_at
    FROM outbox_messages
    ORDER BY id ASC
    LIMIT sqlc.arg(batch_limit)
    FOR UPDATE SKIP LOCKED
)
SELECT
    c.id,
    c.delivery_id,
    c.endpoint_id,
    c.event_id,
    c.trace_context,
    c.created_at,
    e.tenant_id,
    e.event_type,
    e.payload
FROM claimed c
JOIN events e ON e.id = c.event_id
ORDER BY c.id ASC;

-- name: DeleteOutboxByIDs :exec
DELETE FROM outbox_messages
WHERE id = ANY(sqlc.arg(ids)::BIGINT[]);
