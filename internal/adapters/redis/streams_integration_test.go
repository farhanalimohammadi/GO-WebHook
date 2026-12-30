//go:build integration

package redis_test

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres"
	redisadapter "github.com/farhanalimohammadi/GO-WebHook/internal/adapters/redis"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/relay"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/clock"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
)

func setupPhase2Env(t *testing.T) (*pgxpool.Pool, *goredis.Client, *redisadapter.StreamClient) {
	t.Helper()
	ctx := context.Background()

	pgContainer, err := tcpostgres.Run(ctx,
		"postgres:17-alpine",
		tcpostgres.WithDatabase("webhook_p2"),
		tcpostgres.WithUsername("webhook"),
		tcpostgres.WithPassword("webhook"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(func() { _ = pgContainer.Terminate(context.Background()) })

	pgDSN, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("postgres dsn: %v", err)
	}

	redisContainer, err := tcredis.Run(ctx, "redis:7.4-alpine")
	if err != nil {
		t.Fatalf("start redis: %v", err)
	}
	t.Cleanup(func() { _ = redisContainer.Terminate(context.Background()) })

	redisEndpoint, err := redisContainer.Endpoint(ctx, "")
	if err != nil {
		t.Fatalf("redis endpoint: %v", err)
	}

	pool, err := postgres.NewPool(ctx, config.PostgresConfig{
		DSN:             config.Secret(pgDSN),
		MaxConns:        20,
		MinConns:        2,
		MaxConnLifetime: 5 * time.Minute,
		MaxConnIdleTime: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("connect postgres: %v", err)
	}
	t.Cleanup(pool.Close)

	for _, f := range []string{"000001_init_schema.up.sql", "000002_initial_partitions.up.sql"} {
		p := filepath.Join("..", "..", "..", "migrations", f)
		rawSQL, readErr := os.ReadFile(p)
		if readErr != nil {
			t.Fatalf("read migration %s: %v", f, readErr)
		}
		if _, execErr := pool.Exec(ctx, string(rawSQL)); execErr != nil {
			t.Fatalf("exec migration %s: %v", f, execErr)
		}
	}

	rdb := redisadapter.NewClient(config.RedisConfig{Addr: redisEndpoint, PoolSize: 20})
	if err = redisadapter.HealthCheck(ctx, rdb); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	streamCfg := config.StreamConfig{
		Prefix:     "webhooks:stream",
		ShardCount: 16,
		GroupName:  "webhook-workers",
	}
	sc := redisadapter.NewStreamClient(rdb, streamCfg)
	if err = sc.EnsureGroups(ctx); err != nil {
		t.Fatalf("EnsureGroups: %v", err)
	}

	return pool, rdb, sc
}

func TestPhase2ConcurrentRelaysAndShardedStreams(t *testing.T) {
	pool, rdb, sc := setupPhase2Env(t)
	ctx := context.Background()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))

	// Seed 1 tenant, 10 endpoints, and 150 events fanned out to all 10 endpoints = 1,500 outbox rows.
	// Every event_id is shared by 10 outbox rows to prove CTE SKIP LOCKED never contends on events.
	tenantID := uuid.Must(uuid.NewV7())
	if _, err := pool.Exec(ctx,
		`INSERT INTO tenants (id, name, api_key_prefix, api_key_hash) VALUES ($1, 'RelayCorp', 'whk_live_relay1', $2)`,
		tenantID, []byte("01234567890123456789012345678901"),
	); err != nil {
		t.Fatalf("seed tenant: %v", err)
	}

	const numEndpoints = 10
	const numEvents = 150
	const totalRows = numEndpoints * numEvents

	endpointIDs := make([]uuid.UUID, numEndpoints)
	for i := range numEndpoints {
		epID := uuid.Must(uuid.NewV7())
		endpointIDs[i] = epID
		if _, err := pool.Exec(ctx,
			`INSERT INTO endpoints (id, tenant_id, url, signing_secret_enc) VALUES ($1, $2, $3, $4)`,
			epID, tenantID, fmt.Sprintf("https://hooks.example.com/ep-%d", i), []byte("encrypted-secret"),
		); err != nil {
			t.Fatalf("seed endpoint %d: %v", i, err)
		}
	}

	now := time.Now().UTC()
	txMgr := postgres.NewTxManager(pool)
	deliveryRepo := postgres.NewDeliveryRepo(pool)
	outboxRepo := postgres.NewOutboxRepo(pool)

	for e := range numEvents {
		evID := uuid.Must(uuid.NewV7())
		payload := []byte(fmt.Sprintf(`{"seq":%d}`, e))
		if _, err := pool.Exec(ctx,
			`INSERT INTO events (id, tenant_id, idempotency_key, payload_hash, event_type, payload, created_at) VALUES ($1, $2, $3, $4, 'order.paid', $5, $6)`,
			evID, tenantID, fmt.Sprintf("idem-%d", e), []byte("hash"), payload, now,
		); err != nil {
			t.Fatalf("seed event %d: %v", e, err)
		}

		dlvs := make([]domain.Delivery, 0, numEndpoints)
		outs := make([]domain.OutboxMessage, 0, numEndpoints)
		for _, epID := range endpointIDs {
			dID := uuid.Must(uuid.NewV7())
			dlvs = append(dlvs, domain.Delivery{
				ID:           domain.DeliveryID(dID.String()),
				TenantID:     domain.TenantID(tenantID.String()),
				EventID:      domain.EventID(evID.String()),
				EndpointID:   domain.EndpointID(epID.String()),
				Status:       domain.DeliveryStatusPending,
				ScheduledAt:  now,
				ExpiresAt:    now.Add(24 * time.Hour),
				TraceContext: "00-trace-span-01",
				CreatedAt:    now,
				UpdatedAt:    now,
			})
			outs = append(outs, domain.OutboxMessage{
				DeliveryID:   domain.DeliveryID(dID.String()),
				EndpointID:   domain.EndpointID(epID.String()),
				EventID:      domain.EventID(evID.String()),
				TraceContext: "00-trace-span-01",
				CreatedAt:    now,
			})
		}
		if err := deliveryRepo.CreateBatch(ctx, dlvs); err != nil {
			t.Fatalf("seed deliveries: %v", err)
		}
		if err := outboxRepo.CreateBatch(ctx, outs); err != nil {
			t.Fatalf("seed outbox: %v", err)
		}
	}

	// 1. Run 3 concurrent Relay instances simultaneously.
	relayCtx, stopRelays := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for range 3 {
		svc := relay.NewService(relay.Config{
			Tx:             txMgr,
			Outbox:         outboxRepo,
			Producer:       sc,
			Clock:          clock.NewReal(),
			Logger:         log,
			BatchSize:      50,
			MinPollWait:    5 * time.Millisecond,
			MaxPollWait:    50 * time.Millisecond,
			PublishTimeout: 2 * time.Second,
		})
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = svc.Run(relayCtx, context.Background())
		}()
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		var remaining int
		_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_messages`).Scan(&remaining)
		if remaining == 0 {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	stopRelays()
	wg.Wait()

	var remaining int
	_ = pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_messages`).Scan(&remaining)
	if remaining != 0 {
		t.Fatalf("expected 0 remaining outbox rows after 3 concurrent relays, got %d", remaining)
	}

	// Drain all messages via ReadGroup & AckAndDelete; verify 1,500 unique deliveries, 0 duplicates, exact shards.
	seen := make(map[domain.DeliveryID]struct{}, totalRows)
	for len(seen) < totalRows {
		msgs, err := sc.ReadGroup(ctx, "verifier-consumer", 50, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("ReadGroup failed: %v", err)
		}
		if len(msgs) == 0 {
			break
		}
		byShard := make(map[int][]string)
		for _, m := range msgs {
			wantShard := sc.Sharder().ShardForEndpoint(m.Envelope.EndpointID)
			if m.Shard != wantShard {
				t.Fatalf("message %s landed in shard %d, want %d", m.Envelope.DeliveryID, m.Shard, wantShard)
			}
			if _, dup := seen[m.Envelope.DeliveryID]; dup {
				t.Fatalf("DUPLICATE delivery published by concurrent relays: %s", m.Envelope.DeliveryID)
			}
			if len(m.Envelope.Payload) == 0 || m.Envelope.TraceContext != "00-trace-span-01" {
				t.Fatalf("incomplete envelope: %+v", m.Envelope)
			}
			seen[m.Envelope.DeliveryID] = struct{}{}
			byShard[m.Shard] = append(byShard[m.Shard], m.StreamMsgID)
		}
		for sh, ids := range byShard {
			if err := sc.AckAndDelete(ctx, sh, ids...); err != nil {
				t.Fatalf("AckAndDelete shard %d failed: %v", sh, err)
			}
		}
	}
	if len(seen) != totalRows {
		t.Fatalf("expected %d unique messages across shards, got %d", totalRows, len(seen))
	}

	// 5. Verify XACK + XDEL memory hygiene: XLEN == 0 on all 16 shards and PendingSummary == 0.
	pendingTotal, err := sc.PendingSummary(ctx)
	if err != nil || pendingTotal != 0 {
		t.Fatalf("expected PendingSummary=0, got %d (err=%v)", pendingTotal, err)
	}
	for sh := range sc.Sharder().ShardCount() {
		xlen, xErr := rdb.XLen(ctx, sc.Sharder().StreamKey(sh)).Result()
		if xErr != nil || xlen != 0 {
			t.Fatalf("expected XLEN=0 on shard %d after AckAndDelete, got %d (err=%v)", sh, xlen, xErr)
		}
	}

	// 2. Fair Rotating ReadGroup: flood shardA (50 msgs) & put 3 msgs on shardB -> first ReadGroup returns BOTH.
	epA := domain.EndpointID("ep-noisy-alpha")
	epB := domain.EndpointID("ep-quiet-beta")
	shardA := sc.Sharder().ShardForEndpoint(epA)
	for i := 0; sc.Sharder().ShardForEndpoint(epB) == shardA; i++ {
		epB = domain.EndpointID(fmt.Sprintf("ep-quiet-beta-%d", i))
	}
	shardB := sc.Sharder().ShardForEndpoint(epB)

	flood := make([]domain.StreamEnvelope, 0, 53)
	for i := range 50 {
		flood = append(flood, domain.StreamEnvelope{
			DeliveryID: domain.DeliveryID(fmt.Sprintf("noisy-%d", i)),
			EndpointID: epA,
			EventType:  "flood",
			Payload:    []byte(`{}`),
		})
	}
	for i := range 3 {
		flood = append(flood, domain.StreamEnvelope{
			DeliveryID: domain.DeliveryID(fmt.Sprintf("quiet-%d", i)),
			EndpointID: epB,
			EventType:  "quiet",
			Payload:    []byte(`{}`),
		})
	}
	for i, pubErr := range sc.PublishBatch(ctx, flood) {
		if pubErr != nil {
			t.Fatalf("flood publish %d failed: %v", i, pubErr)
		}
	}

	firstBatch, err := sc.ReadGroup(ctx, "fair-consumer", 2, 100*time.Millisecond)
	if err != nil {
		t.Fatalf("fair ReadGroup failed: %v", err)
	}
	var gotA, gotB int
	for _, m := range firstBatch {
		if m.Shard == shardA {
			gotA++
		}
		if m.Shard == shardB {
			gotB++
		}
		_ = sc.AckAndDelete(ctx, m.Shard, m.StreamMsgID)
	}
	if gotA == 0 || gotB == 0 {
		t.Fatalf("expected fair single ReadGroup to return both noisy shard (%d) and quiet shard (%d); gotA=%d gotB=%d",
			shardA, shardB, gotA, gotB)
	}

	// Clean up remaining flood messages on shardA/shardB.
	for {
		rest, rErr := sc.ReadGroup(ctx, "fair-consumer", 100, 50*time.Millisecond)
		if rErr != nil || len(rest) == 0 {
			break
		}
		for _, m := range rest {
			_ = sc.AckAndDelete(ctx, m.Shard, m.StreamMsgID)
		}
	}

	// 3. Consumer Death + XAUTOCLAIM Recovery.
	epRecovery := domain.EndpointID("ep-recovery-test")
	recShard := sc.Sharder().ShardForEndpoint(epRecovery)
	recEnvs := make([]domain.StreamEnvelope, 5)
	for i := range 5 {
		recEnvs[i] = domain.StreamEnvelope{
			DeliveryID: domain.DeliveryID(fmt.Sprintf("rec-%d", i)),
			EndpointID: epRecovery,
			EventType:  "recover.me",
			Payload:    []byte(`{"r":1}`),
		}
	}
	_ = sc.PublishBatch(ctx, recEnvs)

	deadMsgs, err := sc.ReadGroup(ctx, "dead-consumer", 10, 100*time.Millisecond)
	if err != nil || len(deadMsgs) != 5 {
		t.Fatalf("dead-consumer expected 5 messages, got %d (err=%v)", len(deadMsgs), err)
	}
	// dead-consumer crashes without AckAndDelete!
	if pCount, _ := sc.PendingSummary(ctx); pCount != 5 {
		t.Fatalf("expected 5 pending messages from dead-consumer, got %d", pCount)
	}

	time.Sleep(120 * time.Millisecond)
	claimRes, err := sc.ClaimStale(ctx, recShard, "healthy-consumer", 80*time.Millisecond, 20, 5)
	if err != nil {
		t.Fatalf("ClaimStale failed: %v", err)
	}
	if len(claimRes.Messages) != 5 || len(claimRes.PoisonPills) != 0 {
		t.Fatalf("expected 5 recovered messages and 0 poison pills, got %d/%d", len(claimRes.Messages), len(claimRes.PoisonPills))
	}
	for _, m := range claimRes.Messages {
		_ = sc.AckAndDelete(ctx, m.Shard, m.StreamMsgID)
	}

	// 4. Poison Pill Detection (DeliveryCount > maxReclaims=3).
	epPoison := domain.EndpointID("ep-poison-test")
	poisonShard := sc.Sharder().ShardForEndpoint(epPoison)
	_ = sc.PublishBatch(ctx, []domain.StreamEnvelope{{
		DeliveryID: "poison-delivery-1",
		EndpointID: epPoison,
		EventType:  "crash.worker",
		Payload:    []byte(`{"bad":true}`),
	}})

	// Delivery #1 (read by c0 and never acked).
	pMsgs, err := sc.ReadGroup(ctx, "c0", 5, 100*time.Millisecond)
	if err != nil || len(pMsgs) != 1 {
		t.Fatalf("poison initial read failed: len=%d err=%v", len(pMsgs), err)
	}
	// Reclaim #2 and #3 (still <= maxReclaims=3).
	for attempt := 2; attempt <= 3; attempt++ {
		time.Sleep(70 * time.Millisecond)
		res, cErr := sc.ClaimStale(ctx, poisonShard, fmt.Sprintf("c%d", attempt), 40*time.Millisecond, 10, 3)
		if cErr != nil || len(res.Messages) != 1 || len(res.PoisonPills) != 0 {
			t.Fatalf("reclaim #%d expected normal message, got msgs=%d poison=%d err=%v", attempt, len(res.Messages), len(res.PoisonPills), cErr)
		}
	}
	// Reclaim #4 (DeliveryCount=4 > maxReclaims=3 -> MUST be quarantined in PoisonPills!).
	time.Sleep(70 * time.Millisecond)
	poisonRes, err := sc.ClaimStale(ctx, poisonShard, "c4", 40*time.Millisecond, 10, 3)
	if err != nil {
		t.Fatalf("poison ClaimStale failed: %v", err)
	}
	if len(poisonRes.Messages) != 0 || len(poisonRes.PoisonPills) != 1 {
		t.Fatalf("expected 0 messages and 1 poison pill, got %d/%d", len(poisonRes.Messages), len(poisonRes.PoisonPills))
	}
	if poisonRes.PoisonPills[0].DeliveryCount != 4 || poisonRes.PoisonPills[0].Message.Envelope.DeliveryID != "poison-delivery-1" {
		t.Fatalf("unexpected poison pill metadata: %+v", poisonRes.PoisonPills[0])
	}
	if err = sc.AckAndDelete(ctx, poisonShard, poisonRes.PoisonPills[0].Message.StreamMsgID); err != nil {
		t.Fatalf("ack poison pill: %v", err)
	}
}
