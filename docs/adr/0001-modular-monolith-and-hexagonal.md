# ADR-0001: Modular Monolith (Multi-Binary) with Hexagonal Architecture

- **Status:** Accepted
- **Date:** 2026-12-30

## Context

A distributed webhook delivery engine consists of four workloads with radically different scaling profiles:
1. **Ingestion & Control Plane API (`cmd/api`)**: CPU/JSON-light, latency-sensitive HTTP traffic.
2. **Outbox Relay (`cmd/relay`)**: Database polling workload bounded by PostgreSQL IOPS.
3. **Delivery Worker (`cmd/worker`)**: I/O-bound outbound HTTP fan-out that must scale horizontally during traffic spikes and slow-consumer events.
4. **Retry Scheduler & Reconciler (`cmd/scheduler`)**: Low-CPU, high-availability periodic Redis/PostgreSQL coordination.

Splitting these four components into four separate Git repositories introduces high operational overhead (duplicated domain types, versioned internal libraries, synchronized schema rollouts, and slow cross-repo refactoring). Conversely, deploying everything inside a single monolithic runtime couples API latency directly to slow outbound webhook workers.

## Decision

We adopt a **Single-Repository Modular Monolith** that compiles into **four independent Go binaries** (`cmd/api`, `cmd/relay`, `cmd/worker`, `cmd/scheduler`), structured strictly with **Hexagonal Architecture (Ports & Adapters)**:

- `internal/domain`: Pure Go standard library only (no `net/http`, `pgx`, `redis`, or `platform` imports).
- `internal/ports`: Focused interfaces referencing only `domain` and stdlib.
- `internal/app`: Use-cases and orchestration depending only on `ports`, `domain`, and stdlib (`log/slog`, `golang.org/x/sync`).
- `internal/adapters`: Technical implementations (`postgres`, `redis`, `httpapi`, `sender`).
- `internal/platform`: Business-agnostic runtime infrastructure (`config`, `logger`, `lifecycle`, `clock`, `id`, `crypto`, `buildinfo`, `observability`).

Boundary violations are prevented **mechanically** using `depguard` rules in `.golangci.yml` rather than relying on code-review discipline alone.

## Consequences

### Positive
- Atomic cross-service schema, contract, and domain changes in a single PR and CI pipeline.
- Independent horizontal scaling and isolated failure domains for each of the four runtimes.
- Zero external framework lock-in inside business logic (`domain` and `app`), enabling fast deterministic unit tests with `-race -shuffle=on`.
- Each binary compiles to a tiny static Distroless container image (`< 15 MB`) containing only its own entry point.

### Negative / Trade-offs
- Requires strict lint enforcement (`depguard`) to prevent shortcut imports between layers as the codebase grows.
- CI builds four binaries/images per release, mitigated by BuildKit layer caching and shared Go build caches.

## Alternatives Considered

- **Four Separate Microservice Repositories:** Rejected due to unnecessary multi-repo release coordination overhead and shared PostgreSQL/Redis schema coupling.
- **Single Monolithic Runtime (1 Binary):** Rejected because outbound webhook spikes or slow customer targets would share memory/CPU and risk degrading inbound ingestion API latency.
