//go:build integration

package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	goredis "github.com/redis/go-redis/v9"
	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/httpapi"
	"github.com/farhanalimohammadi/GO-WebHook/internal/adapters/postgres"
	redisadapter "github.com/farhanalimohammadi/GO-WebHook/internal/adapters/redis"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/controlplane"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/ingest"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/clock"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/crypto"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/id"
)

const (
	testAdminKey     = "test-super-admin-key-2026"
	testMasterKeyHex = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
)

type testEnv struct {
	pool   *pgxpool.Pool
	rdb    *goredis.Client
	cipher *crypto.AESCipher
	srv    *httptest.Server
}

func setupIntegrationEnv(t *testing.T) *testEnv {
	t.Helper()
	ctx := context.Background()

	pgContainer, err := tcpostgres.Run(ctx,
		"postgres:17-alpine",
		tcpostgres.WithDatabase("webhook_test"),
		tcpostgres.WithUsername("webhook"),
		tcpostgres.WithPassword("webhook"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(30*time.Second),
		),
	)
	if err != nil {
		t.Fatalf("start postgres container: %v", err)
	}
	t.Cleanup(func() { _ = pgContainer.Terminate(context.Background()) })

	pgDSN, err := pgContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("get postgres dsn: %v", err)
	}

	redisContainer, err := tcredis.Run(ctx, "redis:7.4-alpine")
	if err != nil {
		t.Fatalf("start redis container: %v", err)
	}
	t.Cleanup(func() { _ = redisContainer.Terminate(context.Background()) })

	redisEndpoint, err := redisContainer.Endpoint(ctx, "")
	if err != nil {
		t.Fatalf("get redis endpoint: %v", err)
	}

	pool, err := postgres.NewPool(ctx, config.PostgresConfig{
		DSN:             config.Secret(pgDSN),
		MaxConns:        20,
		MinConns:        2,
		MaxConnLifetime: 5 * time.Minute,
		MaxConnIdleTime: 2 * time.Minute,
	})
	if err != nil {
		t.Fatalf("connect postgres pool: %v", err)
	}
	t.Cleanup(pool.Close)

	applyMigrations(t, ctx, pool)

	rdb := redisadapter.NewClient(config.RedisConfig{
		Addr:     redisEndpoint,
		PoolSize: 20,
	})
	if err = redisadapter.HealthCheck(ctx, rdb); err != nil {
		t.Fatalf("ping redis: %v", err)
	}
	t.Cleanup(func() { _ = rdb.Close() })

	cipher, err := crypto.NewAESCipherFromHex(testMasterKeyHex)
	if err != nil {
		t.Fatalf("init cipher: %v", err)
	}

	srv := buildTestServer(pool, rdb, cipher)
	t.Cleanup(srv.Close)

	return &testEnv{
		pool:   pool,
		rdb:    rdb,
		cipher: cipher,
		srv:    srv,
	}
}

func buildTestServer(pool *pgxpool.Pool, rdb *goredis.Client, cipher *crypto.AESCipher) *httptest.Server {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	txMgr := postgres.NewTxManager(pool)
	tenantRepo := postgres.NewTenantRepo(pool)
	endpointRepo := postgres.NewEndpointRepo(pool)
	eventRepo := postgres.NewEventRepo(pool)
	deliveryRepo := postgres.NewDeliveryRepo(pool)
	outboxRepo := postgres.NewOutboxRepo(pool)

	idemCache := redisadapter.NewIdempotencyCache(rdb)
	configBus := redisadapter.NewConfigBus(rdb)
	clk := clock.NewReal()
	idGen := id.NewUUIDv7()

	ingestSvc := ingest.NewService(ingest.Config{
		Tx:             txMgr,
		Events:         eventRepo,
		Endpoints:      endpointRepo,
		Deliveries:     deliveryRepo,
		Outbox:         outboxRepo,
		IdemCache:      idemCache,
		Clock:          clk,
		IDGen:          idGen,
		Logger:         log,
		IdempotencyTTL: 24 * time.Hour,
	})

	cpSvc := controlplane.NewService(controlplane.Config{
		Tx:                txMgr,
		Tenants:           tenantRepo,
		Endpoints:         endpointRepo,
		Deliveries:        deliveryRepo,
		Outbox:            outboxRepo,
		Cipher:            cipher,
		ConfigBus:         configBus,
		Clock:             clk,
		IDGen:             idGen,
		Logger:            log,
		AllowInsecureHTTP: false,
	})

	router := httpapi.NewRouter(httpapi.RouterConfig{
		Ingest:       ingestSvc,
		ControlPlane: cpSvc,
		IDGen:        idGen,
		Logger:       log,
		AdminAPIKey:  config.Secret(testAdminKey),
		MaxBodyBytes: 262144,
	})

	return httptest.NewServer(router)
}

func applyMigrations(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	files := []string{
		"000001_init_schema.up.sql",
		"000002_initial_partitions.up.sql",
	}
	for _, f := range files {
		p := filepath.Join("..", "..", "..", "migrations", f)
		sqlBytes, err := os.ReadFile(p)
		if err != nil {
			t.Fatalf("read migration %s: %v", p, err)
		}
		if _, err = pool.Exec(ctx, string(sqlBytes)); err != nil {
			t.Fatalf("exec migration %s: %v", f, err)
		}
	}
}

func doJSON(t *testing.T, method, url string, headers map[string]string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader = http.NoBody
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(context.Background(), method, url, reader)
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("http do %s %s: %v", method, url, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp.StatusCode, raw
}

func createTestTenant(t *testing.T, baseURL, name string) (tenantID, apiKey string) {
	t.Helper()
	status, raw := doJSON(t, http.MethodPost, baseURL+"/v1/admin/tenants",
		map[string]string{"X-Admin-Key": testAdminKey},
		map[string]string{"name": name},
	)
	if status != http.StatusCreated {
		t.Fatalf("create tenant failed: status=%d body=%s", status, string(raw))
	}
	var out struct {
		ID     string `json:"id"`
		APIKey string `json:"api_key"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("decode tenant response: %v", err)
	}
	return out.ID, out.APIKey
}

func TestPhase1EndToEndIntegration(t *testing.T) {
	env := setupIntegrationEnv(t)
	ctx := context.Background()

	// 1. Tenant bootstrap & secret encryption at rest + cursor pagination.
	_, apiKey := createTestTenant(t, env.srv.URL, "Acme Corp")
	authHeaders := map[string]string{"Authorization": "Bearer " + apiKey}

	// Unauthorized access check.
	unauthStatus, _ := doJSON(t, http.MethodGet, env.srv.URL+"/v1/endpoints", nil, nil)
	if unauthStatus != http.StatusUnauthorized {
		t.Fatalf("expected 401 without Bearer token, got %d", unauthStatus)
	}

	// Create 3 endpoints: wildcard "*", prefix "invoice.*", unrelated "user.created", plus 1 disabled "*".
	createEP := func(url string, eventTypes []string, enabled bool) (string, string) {
		status, raw := doJSON(t, http.MethodPost, env.srv.URL+"/v1/endpoints", authHeaders, map[string]any{
			"url":         url,
			"event_types": eventTypes,
			"enabled":     enabled,
		})
		if status != http.StatusCreated {
			t.Fatalf("create endpoint %s failed: status=%d body=%s", url, status, string(raw))
		}
		var out struct {
			ID            string `json:"id"`
			SigningSecret string `json:"signing_secret"`
		}
		if err := json.Unmarshal(raw, &out); err != nil {
			t.Fatalf("decode endpoint: %v", err)
		}
		return out.ID, out.SigningSecret
	}

	epAllID, epAllSecret := createEP("https://hooks.acme.example/all", []string{"*"}, true)
	epInvID, _ := createEP("https://hooks.acme.example/inv", []string{"invoice.*"}, true)
	_, _ = createEP("https://hooks.acme.example/users", []string{"user.created"}, true)
	_, _ = createEP("https://hooks.acme.example/disabled", []string{"*"}, false)

	// Verify signing_secret_enc is encrypted in PostgreSQL (NOT plaintext) and decrypts to epAllSecret.
	var storedEnc []byte
	if err := env.pool.QueryRow(ctx, `SELECT signing_secret_enc FROM endpoints WHERE id = $1`, epAllID).Scan(&storedEnc); err != nil {
		t.Fatalf("query stored signing_secret_enc: %v", err)
	}
	if bytes.Contains(storedEnc, []byte(epAllSecret)) {
		t.Fatal("SECURITY VIOLATION: signing secret stored as plaintext in PostgreSQL!")
	}
	decrypted, err := env.cipher.Decrypt(storedEnc)
	if err != nil || string(decrypted) != epAllSecret {
		t.Fatalf("failed to decrypt stored secret: err=%v", err)
	}

	// Verify GET /v1/endpoints never returns signing_secret and supports cursor pagination.
	listStatus1, rawList1 := doJSON(t, http.MethodGet, env.srv.URL+"/v1/endpoints?limit=2", authHeaders, nil)
	if listStatus1 != http.StatusOK {
		t.Fatalf("list endpoints page 1 failed: %d %s", listStatus1, string(rawList1))
	}
	if strings.Contains(string(rawList1), "whsec_") {
		t.Fatal("GET /v1/endpoints leaked signing secret!")
	}
	var page1 struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"next_cursor"`
	}
	_ = json.Unmarshal(rawList1, &page1)
	if len(page1.Items) != 2 || page1.NextCursor == nil {
		t.Fatalf("expected 2 items and next_cursor on page 1, got len=%d cursor=%v", len(page1.Items), page1.NextCursor)
	}
	listStatus2, rawList2 := doJSON(t, http.MethodGet, env.srv.URL+"/v1/endpoints?limit=2&cursor="+*page1.NextCursor, authHeaders, nil)
	if listStatus2 != http.StatusOK {
		t.Fatalf("list endpoints page 2 failed: %d", listStatus2)
	}
	var page2 struct {
		Items      []map[string]any `json:"items"`
		NextCursor *string          `json:"next_cursor"`
	}
	_ = json.Unmarshal(rawList2, &page2)
	if len(page2.Items) != 2 || page2.NextCursor != nil {
		t.Fatalf("expected 2 items and nil cursor on page 2, got len=%d cursor=%v", len(page2.Items), page2.NextCursor)
	}

	// 2 & 3. Concurrent Idempotency Race (20 goroutines) + Wildcard Fan-out + Outbox Atomicity.
	const concurrentReqs = 20
	const traceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"

	var wg sync.WaitGroup
	eventIDs := make([]string, concurrentReqs)
	var statusErrors atomic.Int32

	for i := range concurrentReqs {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			headers := map[string]string{
				"Authorization":   "Bearer " + apiKey,
				"Idempotency-Key": "race-key-invoice-001",
				"traceparent":     traceParent,
			}
			status, raw := doJSON(t, http.MethodPost, env.srv.URL+"/v1/events", headers, map[string]any{
				"event_type": "invoice.paid",
				"payload":    map[string]any{"invoice_id": "inv_999", "amount": 5000},
			})
			if status != http.StatusAccepted {
				statusErrors.Add(1)
				return
			}
			var out struct {
				EventID string `json:"event_id"`
			}
			_ = json.Unmarshal(raw, &out)
			eventIDs[idx] = out.EventID
		}()
	}
	wg.Wait()

	if statusErrors.Load() != 0 {
		t.Fatalf("expected all %d concurrent idempotent requests to return 202, had %d errors", concurrentReqs, statusErrors.Load())
	}
	firstEventID := eventIDs[0]
	if firstEventID == "" {
		t.Fatal("expected non-empty event_id")
	}
	for i, eid := range eventIDs {
		if eid != firstEventID {
			t.Fatalf("request %d got mismatched event_id: %s vs %s", i, eid, firstEventID)
		}
	}

	var eventCount, deliveryCount, outboxCount int
	_ = env.pool.QueryRow(ctx, `SELECT COUNT(*) FROM events WHERE idempotency_key = 'race-key-invoice-001'`).Scan(&eventCount)
	_ = env.pool.QueryRow(ctx, `SELECT COUNT(*) FROM deliveries WHERE event_id = $1`, firstEventID).Scan(&deliveryCount)
	_ = env.pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_messages WHERE event_id = $1 AND trace_context = $2`, firstEventID, traceParent).Scan(&outboxCount)

	if eventCount != 1 || deliveryCount != 2 || outboxCount != 2 {
		t.Fatalf("atomic fan-out mismatch: events=%d deliveries=%d outbox=%d (want 1/2/2)", eventCount, deliveryCount, outboxCount)
	}

	// Same Idempotency-Key with different payload -> 409 Conflict.
	conflictStatus, _ := doJSON(t, http.MethodPost, env.srv.URL+"/v1/events", map[string]string{
		"Authorization":   "Bearer " + apiKey,
		"Idempotency-Key": "race-key-invoice-001",
	}, map[string]any{
		"event_type": "invoice.paid",
		"payload":    map[string]any{"invoice_id": "inv_999", "amount": 9999},
	})
	if conflictStatus != http.StatusConflict {
		t.Fatalf("expected 409 Conflict on payload mismatch, got %d", conflictStatus)
	}

	// 4. Redis Outage Fail-Open Test (server wired to unreachable Redis still ingests & deduplicates via Postgres).
	deadRedis := redisadapter.NewClient(config.RedisConfig{Addr: "127.0.0.1:1", PoolSize: 2})
	defer deadRedis.Close()
	failOpenSrv := buildTestServer(env.pool, deadRedis, env.cipher)
	defer failOpenSrv.Close()

	foHeaders := map[string]string{
		"Authorization":   "Bearer " + apiKey,
		"Idempotency-Key": "fail-open-redis-down-1",
	}
	foStatus1, foRaw1 := doJSON(t, http.MethodPost, failOpenSrv.URL+"/v1/events", foHeaders, map[string]any{
		"event_type": "invoice.created",
		"payload":    map[string]any{"ok": true},
	})
	foStatus2, foRaw2 := doJSON(t, http.MethodPost, failOpenSrv.URL+"/v1/events", foHeaders, map[string]any{
		"event_type": "invoice.created",
		"payload":    map[string]any{"ok": true},
	})
	if foStatus1 != http.StatusAccepted || foStatus2 != http.StatusAccepted {
		t.Fatalf("fail-open failed: status1=%d status2=%d", foStatus1, foStatus2)
	}
	var foOut1, foOut2 struct {
		EventID          string `json:"event_id"`
		IdempotentReplay bool   `json:"idempotent_replay"`
	}
	_ = json.Unmarshal(foRaw1, &foOut1)
	_ = json.Unmarshal(foRaw2, &foOut2)
	if foOut1.EventID != foOut2.EventID || !foOut2.IdempotentReplay {
		t.Fatalf("expected Postgres authoritative dedup on fail-open: out1=%+v out2=%+v", foOut1, foOut2)
	}

	// 5. Zero-Downtime Secret Rotation + Redis Pub/Sub Invalidation.
	pubsub := env.rdb.Subscribe(ctx, redisadapter.ConfigInvalidationChannel)
	defer pubsub.Close()
	if _, err = pubsub.Receive(ctx); err != nil {
		t.Fatalf("subscribe to invalidation channel: %v", err)
	}

	rotStatus, rotRaw := doJSON(t, http.MethodPost, env.srv.URL+"/v1/endpoints/"+epInvID+"/rotate-secret", authHeaders, map[string]any{
		"grace_period_seconds": 3600,
	})
	if rotStatus != http.StatusOK {
		t.Fatalf("rotate secret failed: status=%d body=%s", rotStatus, string(rotRaw))
	}

	select {
	case msg := <-pubsub.Channel():
		if msg.Payload != epInvID {
			t.Fatalf("expected invalidation payload %s, got %s", epInvID, msg.Payload)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("timed out waiting for Redis Pub/Sub invalidation message")
	}

	var prevEnc []byte
	var prevExp *time.Time
	if err = env.pool.QueryRow(ctx, `SELECT previous_secret_enc, previous_secret_expires_at FROM endpoints WHERE id = $1`, epInvID).Scan(&prevEnc, &prevExp); err != nil {
		t.Fatalf("query rotated endpoint: %v", err)
	}
	if len(prevEnc) == 0 || prevExp == nil || time.Until(*prevExp) < 50*time.Minute {
		t.Fatalf("expected populated previous_secret_enc and ~1h expiry, got len=%d exp=%v", len(prevEnc), prevExp)
	}

	// 6. Concurrent DLQ Replay Race (10 goroutines) -> exactly 1 succeeds (200), 9 get 409, 1 outbox added.
	var targetDeliveryID string
	if err = env.pool.QueryRow(ctx, `SELECT id FROM deliveries WHERE event_id = $1 AND endpoint_id = $2`, firstEventID, epAllID).Scan(&targetDeliveryID); err != nil {
		t.Fatalf("find target delivery: %v", err)
	}
	if _, err = env.pool.Exec(ctx, `UPDATE deliveries SET status = 'dlq', attempt_count = 8, last_status_code = 404, last_error = 'not found' WHERE id = $1`, targetDeliveryID); err != nil {
		t.Fatalf("move delivery to dlq: %v", err)
	}
	var outboxBefore int
	_ = env.pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_messages WHERE delivery_id = $1`, targetDeliveryID).Scan(&outboxBefore)

	const replayReqs = 10
	var okCount, conflictCount atomic.Int32
	for range replayReqs {
		wg.Add(1)
		go func() {
			defer wg.Done()
			status, _ := doJSON(t, http.MethodPost, env.srv.URL+"/v1/dlq/"+targetDeliveryID+"/replay", authHeaders, nil)
			switch status {
			case http.StatusOK:
				okCount.Add(1)
			case http.StatusConflict:
				conflictCount.Add(1)
			}
		}()
	}
	wg.Wait()

	var outboxAfter int
	_ = env.pool.QueryRow(ctx, `SELECT COUNT(*) FROM outbox_messages WHERE delivery_id = $1`, targetDeliveryID).Scan(&outboxAfter)
	if okCount.Load() != 1 || conflictCount.Load() != replayReqs-1 || outboxAfter != outboxBefore+1 {
		t.Fatalf("concurrent DLQ replay race failed: ok=%d conflict=%d outboxDelta=%d (want 1/%d/1)",
			okCount.Load(), conflictCount.Load(), outboxAfter-outboxBefore, replayReqs-1)
	}

	// Test DLQ listing & batch replay.
	if _, err = env.pool.Exec(ctx, `UPDATE deliveries SET status = 'dlq' WHERE event_id = $1`, firstEventID); err != nil {
		t.Fatalf("set deliveries to dlq: %v", err)
	}
	dlqListStatus, dlqListRaw := doJSON(t, http.MethodGet, env.srv.URL+"/v1/dlq?endpoint_id="+epInvID, authHeaders, nil)
	if dlqListStatus != http.StatusOK {
		t.Fatalf("list dlq failed: %d %s", dlqListStatus, string(dlqListRaw))
	}
	batchStatus, batchRaw := doJSON(t, http.MethodPost, env.srv.URL+"/v1/dlq/replay-batch", authHeaders, map[string]any{
		"limit": 10,
	})
	if batchStatus != http.StatusOK {
		t.Fatalf("replay-batch failed: %d %s", batchStatus, string(batchRaw))
	}
	var batchOut struct {
		ReplayedCount int `json:"replayed_count"`
	}
	_ = json.Unmarshal(batchRaw, &batchOut)
	if batchOut.ReplayedCount != 2 {
		t.Fatalf("expected replay-batch to replay 2 deliveries, got %d", batchOut.ReplayedCount)
	}

	// 7. Partitioned delivery_attempts lands in active monthly partition & is readable via GET /v1/deliveries/{id}.
	attemptID, err := uuid.NewV7()
	if err != nil {
		t.Fatalf("new uuidv7: %v", err)
	}
	var tenantID string
	_ = env.pool.QueryRow(ctx, `SELECT tenant_id FROM deliveries WHERE id = $1`, targetDeliveryID).Scan(&tenantID)

	nowUTC := time.Now().UTC()
	if _, err = env.pool.Exec(ctx, `
		INSERT INTO delivery_attempts (id, delivery_id, tenant_id, endpoint_id, attempt_number, http_status_code, latency_ms, response_snippet, created_at)
		VALUES ($1, $2, $3, $4, 1, 200, 42, 'ok', $5)
	`, attemptID, targetDeliveryID, tenantID, epAllID, nowUTC); err != nil {
		t.Fatalf("insert partitioned delivery_attempt: %v", err)
	}

	var partitionTable string
	if err = env.pool.QueryRow(ctx, `SELECT tableoid::regclass::text FROM delivery_attempts WHERE id = $1`, attemptID).Scan(&partitionTable); err != nil {
		t.Fatalf("query partition name: %v", err)
	}
	expectedPart := fmt.Sprintf("delivery_attempts_%s", nowUTC.Format("2006_01"))
	if partitionTable != expectedPart {
		t.Fatalf("expected attempt to land in monthly partition %q, landed in %q", expectedPart, partitionTable)
	}

	detailsStatus, detailsRaw := doJSON(t, http.MethodGet, env.srv.URL+"/v1/deliveries/"+targetDeliveryID, authHeaders, nil)
	if detailsStatus != http.StatusOK {
		t.Fatalf("get delivery details failed: %d %s", detailsStatus, string(detailsRaw))
	}
	var details struct {
		Attempts []struct {
			ID string `json:"id"`
		} `json:"attempts"`
	}
	_ = json.Unmarshal(detailsRaw, &details)
	if len(details.Attempts) != 1 || details.Attempts[0].ID != attemptID.String() {
		t.Fatalf("expected attempt %s in delivery details, got %+v", attemptID, details.Attempts)
	}
}
