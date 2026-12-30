package ingest_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/ingest"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/ports"
)

type fakeTx struct {
	failCommit bool
}

func (f *fakeTx) WithinTx(ctx context.Context, fn func(ctx context.Context) error) error {
	if err := fn(ctx); err != nil {
		return err
	}
	if f.failCommit {
		return errors.New("simulated commit failure")
	}
	return nil
}

type fakeClock struct{ now time.Time }

func (c fakeClock) Now() time.Time { return c.now }

type fakeIDGen struct {
	mu  sync.Mutex
	seq int
}

func (g *fakeIDGen) New() (string, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.seq++
	return fmt.Sprintf("01941234-5678-7000-8000-%012d", g.seq), nil
}

type fakeEventRepo struct {
	mu     sync.Mutex
	byKey  map[string]domain.Event
	errIns error
}

func (r *fakeEventRepo) InsertIfAbsent(_ context.Context, ev domain.Event) (domain.Event, bool, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.errIns != nil {
		return domain.Event{}, false, r.errIns
	}
	k := ev.TenantID.String() + ":" + ev.IdempotencyKey
	if _, exists := r.byKey[k]; exists {
		return domain.Event{}, false, nil
	}
	r.byKey[k] = ev
	return ev, true, nil
}

func (r *fakeEventRepo) GetByIdempotencyKey(_ context.Context, tenantID domain.TenantID, key string) (domain.Event, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ev, ok := r.byKey[tenantID.String()+":"+key]
	if !ok {
		return domain.Event{}, domain.NotFound("event not found", nil)
	}
	return ev, nil
}

type fakeEndpointRepo struct {
	endpoints []domain.Endpoint
}

func (r *fakeEndpointRepo) Create(_ context.Context, ep domain.Endpoint) (domain.Endpoint, error) {
	return ep, nil
}
func (r *fakeEndpointRepo) GetByID(_ context.Context, _ domain.TenantID, id domain.EndpointID) (domain.Endpoint, error) {
	for _, ep := range r.endpoints {
		if ep.ID == id {
			return ep, nil
		}
	}
	return domain.Endpoint{}, domain.NotFound("endpoint not found", nil)
}
func (r *fakeEndpointRepo) List(_ context.Context, _ domain.TenantID, _ *domain.EndpointID, _ int) ([]domain.Endpoint, error) {
	return r.endpoints, nil
}
func (r *fakeEndpointRepo) Update(_ context.Context, ep domain.Endpoint) (domain.Endpoint, error) {
	return ep, nil
}
func (r *fakeEndpointRepo) Delete(_ context.Context, _ domain.TenantID, _ domain.EndpointID) error {
	return nil
}
func (r *fakeEndpointRepo) RotateSecret(_ context.Context, _ domain.TenantID, _ domain.EndpointID, _ []byte, _, _ time.Time) (domain.Endpoint, error) {
	return domain.Endpoint{}, nil
}
func (r *fakeEndpointRepo) FindSubscribed(_ context.Context, _ domain.TenantID, _ []string) ([]domain.Endpoint, error) {
	return r.endpoints, nil
}

type fakeDeliveryRepo struct {
	mu      sync.Mutex
	created []domain.Delivery
}

func (r *fakeDeliveryRepo) CreateBatch(_ context.Context, deliveries []domain.Delivery) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.created = append(r.created, deliveries...)
	return nil
}
func (r *fakeDeliveryRepo) GetByID(_ context.Context, _ domain.TenantID, _ domain.DeliveryID) (domain.Delivery, error) {
	return domain.Delivery{}, nil
}
func (r *fakeDeliveryRepo) ListDLQ(_ context.Context, _ domain.TenantID, _ *domain.EndpointID, _ *domain.DeliveryID, _ int) ([]domain.Delivery, error) {
	return nil, nil
}
func (r *fakeDeliveryRepo) ReplayOneAtomic(_ context.Context, _ domain.TenantID, _ domain.DeliveryID, _, _ time.Time) (domain.ReplayedDelivery, bool, error) {
	return domain.ReplayedDelivery{}, false, nil
}
func (r *fakeDeliveryRepo) ReplayBatchAtomic(_ context.Context, _ domain.TenantID, _ *domain.EndpointID, _ int, _, _ time.Time) ([]domain.ReplayedDelivery, error) {
	return nil, nil
}
func (r *fakeDeliveryRepo) ListAttempts(_ context.Context, _ domain.TenantID, _ domain.DeliveryID, _ int) ([]domain.DeliveryAttempt, error) {
	return nil, nil
}

type fakeOutboxRepo struct {
	mu      sync.Mutex
	created []domain.OutboxMessage
}

func (r *fakeOutboxRepo) CreateBatch(_ context.Context, msgs []domain.OutboxMessage) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.created = append(r.created, msgs...)
	return nil
}

type fakeIdemCache struct {
	mu      sync.Mutex
	store   map[string]ports.CachedEvent
	getErr  error
	setErr  error
	setCall int
}

func (c *fakeIdemCache) Get(_ context.Context, tenantID domain.TenantID, key string) (ports.CachedEvent, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.getErr != nil {
		return ports.CachedEvent{}, false, c.getErr
	}
	v, ok := c.store[tenantID.String()+":"+key]
	return v, ok, nil
}

func (c *fakeIdemCache) Set(_ context.Context, tenantID domain.TenantID, key string, value ports.CachedEvent, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.setCall++
	if c.setErr != nil {
		return c.setErr
	}
	c.store[tenantID.String()+":"+key] = value
	return nil
}

func silentLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(&bytes.Buffer{}, &slog.HandlerOptions{Level: slog.LevelError}))
}

func TestIngestFanOutAndPostCommitCache(t *testing.T) {
	t.Parallel()

	evRepo := &fakeEventRepo{byKey: make(map[string]domain.Event)}
	epRepo := &fakeEndpointRepo{endpoints: []domain.Endpoint{
		{ID: "ep-1", Enabled: true},
		{ID: "ep-2", Enabled: true},
	}}
	dlvRepo := &fakeDeliveryRepo{}
	outRepo := &fakeOutboxRepo{}
	cache := &fakeIdemCache{store: make(map[string]ports.CachedEvent)}

	svc := ingest.NewService(ingest.Config{
		Tx:         &fakeTx{},
		Events:     evRepo,
		Endpoints:  epRepo,
		Deliveries: dlvRepo,
		Outbox:     outRepo,
		IdemCache:  cache,
		Clock:      fakeClock{now: time.Date(2026, 12, 30, 10, 0, 0, 0, time.UTC)},
		IDGen:      &fakeIDGen{},
		Logger:     silentLogger(),
	})

	out1, err := svc.Ingest(context.Background(), ingest.Input{
		TenantID:       "tenant-1",
		IdempotencyKey: "key-1",
		EventType:      "invoice.paid",
		Payload:        []byte(`{"id": 123}`),
		TraceContext:   "00-abc-def-01",
	})
	if err != nil {
		t.Fatalf("first ingest failed: %v", err)
	}
	if out1.DeliveriesQueued != 2 || out1.IdempotentReplay {
		t.Fatalf("unexpected first output: %+v", out1)
	}
	if len(dlvRepo.created) != 2 || len(outRepo.created) != 2 {
		t.Fatalf("expected 2 deliveries and 2 outbox rows, got %d/%d", len(dlvRepo.created), len(outRepo.created))
	}
	if cache.setCall != 1 {
		t.Fatalf("expected post-commit cache write once, got %d", cache.setCall)
	}

	// Repeat with same payload (different whitespace) hits Layer-1 Redis cache.
	out2, err := svc.Ingest(context.Background(), ingest.Input{
		TenantID:       "tenant-1",
		IdempotencyKey: "key-1",
		EventType:      "invoice.paid",
		Payload:        []byte("{\n  \"id\": 123\n}"),
	})
	if err != nil {
		t.Fatalf("idempotent replay failed: %v", err)
	}
	if !out2.IdempotentReplay || out2.EventID != out1.EventID {
		t.Fatalf("expected idempotent replay with same event_id, got %+v", out2)
	}

	// Repeat with DIFFERENT payload must return 409 Conflict.
	_, err = svc.Ingest(context.Background(), ingest.Input{
		TenantID:       "tenant-1",
		IdempotencyKey: "key-1",
		EventType:      "invoice.paid",
		Payload:        []byte(`{"id": 999}`),
	})
	if domain.CodeOf(err) != domain.CodeConflict {
		t.Fatalf("expected CodeConflict on payload mismatch, got %v", err)
	}
}

func TestIngestNeverCachesOnDBFailureAndFailsOpenOnRedisOutage(t *testing.T) {
	t.Parallel()

	// Case 1: DB commit fails -> Redis cache MUST NOT be populated.
	cache := &fakeIdemCache{store: make(map[string]ports.CachedEvent)}
	svcFailDB := ingest.NewService(ingest.Config{
		Tx:         &fakeTx{failCommit: true},
		Events:     &fakeEventRepo{byKey: make(map[string]domain.Event)},
		Endpoints:  &fakeEndpointRepo{},
		Deliveries: &fakeDeliveryRepo{},
		Outbox:     &fakeOutboxRepo{},
		IdemCache:  cache,
		Clock:      fakeClock{now: time.Now().UTC()},
		IDGen:      &fakeIDGen{},
		Logger:     silentLogger(),
	})

	if _, err := svcFailDB.Ingest(context.Background(), ingest.Input{
		TenantID:       "tenant-1",
		IdempotencyKey: "key-db-fail",
		EventType:      "order.created",
		Payload:        []byte(`{"ok":true}`),
	}); err == nil {
		t.Fatal("expected DB failure error")
	}
	if cache.setCall != 0 {
		t.Fatalf("must NOT write to Redis cache when Postgres commit fails; setCall=%d", cache.setCall)
	}

	// Case 2: Redis is down (Get & Set error) -> Fail-open to Postgres succeeds cleanly.
	brokenRedis := &fakeIdemCache{
		store:  make(map[string]ports.CachedEvent),
		getErr: errors.New("redis connection refused"),
		setErr: errors.New("redis connection refused"),
	}
	svcRedisDown := ingest.NewService(ingest.Config{
		Tx:         &fakeTx{},
		Events:     &fakeEventRepo{byKey: make(map[string]domain.Event)},
		Endpoints:  &fakeEndpointRepo{endpoints: []domain.Endpoint{{ID: "ep-1", Enabled: true}}},
		Deliveries: &fakeDeliveryRepo{},
		Outbox:     &fakeOutboxRepo{},
		IdemCache:  brokenRedis,
		Clock:      fakeClock{now: time.Now().UTC()},
		IDGen:      &fakeIDGen{},
		Logger:     silentLogger(),
	})

	out1, err := svcRedisDown.Ingest(context.Background(), ingest.Input{
		TenantID:       "tenant-1",
		IdempotencyKey: "key-redis-down",
		EventType:      "order.created",
		Payload:        []byte(`{"ok":true}`),
	})
	if err != nil || out1.IdempotentReplay || out1.DeliveriesQueued != 1 {
		t.Fatalf("expected fail-open ingest success, got out=%+v err=%v", out1, err)
	}

	// Second call still deduplicated authoritatively by Postgres!
	out2, err := svcRedisDown.Ingest(context.Background(), ingest.Input{
		TenantID:       "tenant-1",
		IdempotencyKey: "key-redis-down",
		EventType:      "order.created",
		Payload:        []byte(`{"ok":true}`),
	})
	if err != nil || !out2.IdempotentReplay || out2.EventID != out1.EventID {
		t.Fatalf("expected Postgres authoritative dedup during Redis outage, got out=%+v err=%v", out2, err)
	}
}
