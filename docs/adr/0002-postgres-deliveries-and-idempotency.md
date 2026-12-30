# ADR-0002: Authoritative `deliveries` Table, `scheduled_at` Reconciliation & Fail-Open Two-Layer Idempotency

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

In a distributed webhook delivery engine promising **At-Least-Once Delivery**, two classic failure modes arise in naive Outbox + Redis architectures:
1. **Durability gap after outbox deletion:** Once `cmd/relay` moves an outbox row into Redis Streams and deletes it from `outbox_messages`, a Redis crash or memory loss would permanently destroy in-flight and retrying deliveries unless PostgreSQL tracks authoritative delivery state.
2. **Idempotency data loss on pre-commit Redis `SET NX`:** Acquiring a Redis `SET NX` lock *before* committing to PostgreSQL causes legitimate client retries to be rejected as duplicates if PostgreSQL times out or rolls back.
3. **False reconciliation during long exponential backoffs:** Scanning `updated_at < NOW() - 5m` falsely flags deliveries legitimately scheduled 25 minutes in the future.

## Decision

1. **Authoritative `deliveries` Table with `scheduled_at`:**
   - Every `(event_id, endpoint_id)` fan-out pair gets an authoritative row in `deliveries` (`status IN ('pending', 'retrying', 'succeeded', 'dlq')`).
   - A single `scheduled_at TIMESTAMPTZ` column represents when the delivery is next eligible (`NOW()` when `pending`, `next_retry_at` when `retrying`), backed by a partial index `ON deliveries (scheduled_at ASC) WHERE status IN ('pending', 'retrying')`.
   - This table simultaneously powers DLQ listing, atomic `UPDATE ... WHERE status = 'dlq' RETURNING` replays (zero double-replay races), and durable Redis outage reconciliation without false early retries.
2. **Fail-Open Post-Commit Two-Layer Idempotency:**
   - Layer 1 (Redis `GET idem:{tenant}:{key}`) serves sub-millisecond repeat hits strictly for *already-committed* events (`event_id:payload_hash`). If Redis is unreachable, ingestion fails open to PostgreSQL.
   - Layer 2 (PostgreSQL `UNIQUE (tenant_id, idempotency_key)` with `INSERT ... ON CONFLICT DO NOTHING`) is the atomic source of truth. Layer 1 cache is populated *only after* the PostgreSQL transaction commits.
3. **Bulk Fan-out & Hierarchical Wildcards via GIN:**
   - Endpoint subscriptions support `*`, `prefix.*`, and exact event types using PostgreSQL GIN array overlap (`event_types && $2::TEXT[]`).
   - Multi-endpoint fan-out inserts `deliveries` and `outbox_messages` in single round-trip `UNNEST` batches inside the same ACID transaction via `ports.TxManager`.
4. **Dynamic Monthly Partitioning for `delivery_attempts`:**
   - Migration `000002` dynamically creates monthly partitions from `NOW()` through `+2 months` plus a `DEFAULT` safety partition so CI and production always land writes in active monthly partitions.

## Consequences

### Positive
- Zero silent event loss during PostgreSQL rollbacks or Redis restarts.
- Concurrent identical `Idempotency-Key` requests serialize safely in PostgreSQL and return identical `event_id` (or `409 Conflict` on payload mismatch).
- Zero double-replay races on concurrent `POST /v1/dlq/{id}/replay` calls.
- Sub-millisecond repeat deduplication in the common path with full high availability if Redis blips.

### Negative / Trade-offs
- Adds one extra table (`deliveries`) alongside `events` and `outbox_messages`, mitigated by single-round-trip `UNNEST` batch inserts and compact partial indexes.

## Alternatives Considered

- **Pre-commit Redis `SET NX EX`:** Rejected because a PostgreSQL failure after `SET NX` permanently blocks valid client retries.
- **Separate `dlq_messages` table:** Rejected because splitting terminal state across two tables complicates replay atomicity and state transitions; a partial index on `deliveries WHERE status = 'dlq'` is simpler and atomic.
