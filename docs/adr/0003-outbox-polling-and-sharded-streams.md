# ADR-0003: CTE-Based Outbox Polling, Partial-OOM Commit & Sharded Redis Streams

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

`cmd/relay` bridges PostgreSQL (`outbox_messages`) and Redis Streams under At-Least-Once Delivery guarantees while supporting multiple concurrent relay replicas and protecting against noisy neighbors:
1. Joining `outbox_messages` with `events` inside a naive `FOR UPDATE SKIP LOCKED` query acquires row locks on `events`, causing unnecessary lock contention across fan-out sibling rows sharing the same `event_id`.
2. A single shared Redis Stream allows one slow/flooding customer endpoint to cause head-of-line blocking for all other tenants.
3. Redis `XACK` does not reclaim Stream memory, and `XAUTOCLAIM` does not return per-message `RetryCount` needed to detect crash-looping poison pills.

## Decision

1. **CTE-Isolated `FOR UPDATE SKIP LOCKED`:**
   - `ClaimOutboxBatch` locks rows strictly inside a `WITH claimed AS (SELECT ... FROM outbox_messages ORDER BY id ASC LIMIT $1 FOR UPDATE SKIP LOCKED)` CTE and performs `JOIN events` outside the CTE, guaranteeing zero locks on `events`.
2. **Partial Commit on Redis `noeviction` OOM:**
   - `PublishBatch` pipelines all `XADD`s under a strict short timeout (`RELAY_PUBLISH_TIMEOUT = 1.5s`) and returns per-item results.
   - If Redis hits `maxmemory` mid-batch, `cmd/relay` deletes and commits **only** the IDs that landed in Redis while leaving failed rows durable in `outbox_messages`, then backs off exponentially.
3. **Cluster-Safe Sharded Streams (`{shard}` Hash-Tags):**
   - Endpoints hash deterministically via `fnv32a(endpoint_id) % 16` into `webhooks:stream:{shard}` (co-located with `webhooks:retry:{shard}` and `webhooks:retry_meta:{shard}` in Phase 4).
   - `ReadGroup` rotates the starting shard index on every call with small per-shard `COUNT` and `BLOCK`, ensuring fair round-robin consumption across tenants in a single Redis round-trip.
4. **Memory Hygiene & Race-Free Poison Pill Detection:**
   - `AckAndDelete` pipelines `XACK` + `XDEL` (avoiding dangerous `MAXLEN` trimming that could drop unprocessed messages).
   - `ClaimStale` runs `XAUTOCLAIM` to transfer ownership atomically, followed by a single pipelined `XPENDING` query on claimed IDs to read exact `RetryCount` and quarantine poison pills exceeding `maxReclaims`.

## Consequences

### Positive
- Multiple `cmd/relay` instances scale linearly with zero duplicate publishes and zero lock contention on `events`.
- Noisy neighbors are isolated per shard both in Streams and (in Phase 4) in Retry ZSETs.
- Redis Stream memory stays proportional to in-flight messages without risking silent eviction.

### Negative / Trade-offs
- Maintaining `N=16` shards requires initializing `N` consumer groups on startup (`EnsureGroups`) and iterating `N` keys during `ClaimStale` / `PendingSummary`, which is negligible (`O(16)` pipelined calls).

## Alternatives Considered

- **Debezium CDC + Kafka Connect:** Rejected due to disproportionate operational complexity (Kafka cluster, Connect workers, WAL replication slot retention hazards) for single-digit thousand EPS workloads.
- **Single Unsharded Redis Stream + `MAXLEN ~`:** Rejected due to head-of-line blocking under noisy-neighbor bursts and risk of silently evicting unprocessed messages during downstream outages.
