-- Core schema for GO-WebHook Distributed Webhook Delivery Engine (Blueprint v2.0)

CREATE TYPE delivery_status AS ENUM ('pending', 'retrying', 'succeeded', 'dlq');

-- 1. Tenants (Multi-Tenancy & API Key Auth)
CREATE TABLE tenants (
    id              UUID PRIMARY KEY,
    name            TEXT NOT NULL,
    api_key_prefix  TEXT NOT NULL UNIQUE,
    api_key_hash    BYTEA NOT NULL,
    enabled         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- 2. Endpoints (Target Webhooks, Zero-Downtime Secret Rotation & Per-Endpoint Limits)
CREATE TABLE endpoints (
    id                          UUID PRIMARY KEY,
    tenant_id                   UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    url                         TEXT NOT NULL,
    description                 TEXT NOT NULL DEFAULT '',
    event_types                 TEXT[] NOT NULL DEFAULT ARRAY['*']::TEXT[],
    signing_secret_enc          BYTEA NOT NULL,
    previous_secret_enc         BYTEA,
    previous_secret_expires_at  TIMESTAMPTZ,
    rate_limit_rps              INT NOT NULL DEFAULT 50 CHECK (rate_limit_rps > 0),
    rate_limit_burst            INT NOT NULL DEFAULT 100 CHECK (rate_limit_burst > 0),
    max_concurrency             INT NOT NULL DEFAULT 10 CHECK (max_concurrency > 0),
    timeout_ms                  INT NOT NULL DEFAULT 10000 CHECK (timeout_ms BETWEEN 500 AND 30000),
    max_attempts                INT NOT NULL DEFAULT 8 CHECK (max_attempts BETWEEN 1 AND 20),
    enabled                     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at                  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_endpoints_tenant_enabled ON endpoints (tenant_id, enabled);
CREATE INDEX idx_endpoints_tenant_id_desc ON endpoints (tenant_id, id DESC);
CREATE INDEX idx_endpoints_event_types_gin ON endpoints USING GIN (event_types);

-- 3. Events (Immutable Source Payload & Layer-2 Atomic Idempotency)
CREATE TABLE events (
    id              UUID PRIMARY KEY,
    tenant_id       UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    idempotency_key TEXT NOT NULL,
    payload_hash    BYTEA NOT NULL,
    event_type      TEXT NOT NULL,
    payload         JSONB NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_events_tenant_idempotency UNIQUE (tenant_id, idempotency_key)
);

CREATE INDEX idx_events_tenant_created ON events (tenant_id, created_at DESC);

-- 4. Deliveries (Durable Source of Truth for Per-Endpoint Delivery State, DLQ & Reconciliation)
CREATE TABLE deliveries (
    id                  UUID PRIMARY KEY,
    tenant_id           UUID NOT NULL REFERENCES tenants(id) ON DELETE CASCADE,
    event_id            UUID NOT NULL REFERENCES events(id) ON DELETE CASCADE,
    endpoint_id         UUID NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
    status              delivery_status NOT NULL DEFAULT 'pending',
    attempt_count       INT NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
    deferral_count      INT NOT NULL DEFAULT 0 CHECK (deferral_count >= 0),
    scheduled_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at          TIMESTAMPTZ NOT NULL,
    last_status_code    INT,
    last_error          TEXT,
    trace_context       TEXT NOT NULL DEFAULT '',
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    CONSTRAINT uq_deliveries_event_endpoint UNIQUE (event_id, endpoint_id)
);

CREATE INDEX idx_deliveries_tenant_dlq
    ON deliveries (tenant_id, id DESC)
    WHERE status = 'dlq';

CREATE INDEX idx_deliveries_tenant_endpoint_dlq
    ON deliveries (tenant_id, endpoint_id, id DESC)
    WHERE status = 'dlq';

CREATE INDEX idx_deliveries_reconcile
    ON deliveries (scheduled_at ASC)
    WHERE status IN ('pending', 'retrying');

-- 5. Outbox Messages (Lightweight Transactional Queue for cmd/relay)
CREATE TABLE outbox_messages (
    id              BIGSERIAL PRIMARY KEY,
    delivery_id     UUID NOT NULL REFERENCES deliveries(id) ON DELETE CASCADE,
    endpoint_id     UUID NOT NULL,
    event_id        UUID NOT NULL,
    trace_context   TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
) WITH (
    fillfactor = 80,
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.01,
    autovacuum_vacuum_cost_limit = 1000
);

-- 6. Delivery Attempts (Monthly Time-Partitioned Audit Log)
CREATE TABLE delivery_attempts (
    id                  UUID NOT NULL,
    delivery_id         UUID NOT NULL,
    tenant_id           UUID NOT NULL,
    endpoint_id         UUID NOT NULL,
    attempt_number      INT NOT NULL CHECK (attempt_number > 0),
    http_status_code    INT,
    latency_ms          INT NOT NULL CHECK (latency_ms >= 0),
    response_snippet    TEXT,
    error_message       TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

CREATE INDEX idx_delivery_attempts_delivery
    ON delivery_attempts (delivery_id, created_at DESC);

CREATE TABLE delivery_attempts_default
    PARTITION OF delivery_attempts DEFAULT;
