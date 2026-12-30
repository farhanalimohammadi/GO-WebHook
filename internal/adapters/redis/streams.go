package redis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
)

const (
	fieldDeliveryID   = "delivery_id"
	fieldTenantID     = "tenant_id"
	fieldEndpointID   = "endpoint_id"
	fieldEventID      = "event_id"
	fieldEventType    = "event_type"
	fieldPayload      = "payload"
	fieldAttempt      = "attempt"
	fieldDeferral     = "deferral"
	fieldTraceContext = "trace_context"
	fieldEnqueuedAt   = "enqueued_at"
)

// StreamClient implements ports.StreamProducer and ports.StreamConsumer over Sharded Redis Streams.
type StreamClient struct {
	client       *goredis.Client
	sharder      Sharder
	groupName    string
	shardKeyMap  map[string]int
	rotateOffset atomic.Uint64
}

func NewStreamClient(client *goredis.Client, cfg config.StreamConfig) *StreamClient {
	sharder := NewSharder(cfg.Prefix, cfg.ShardCount)
	keyMap := make(map[string]int, sharder.ShardCount())
	for i := range sharder.ShardCount() {
		keyMap[sharder.StreamKey(i)] = i
	}
	return &StreamClient{
		client:      client,
		sharder:     sharder,
		groupName:   cfg.GroupName,
		shardKeyMap: keyMap,
	}
}

func (c *StreamClient) Sharder() Sharder {
	return c.sharder
}

// EnsureGroups idempotently creates the consumer group and backing stream for every shard.
func (c *StreamClient) EnsureGroups(ctx context.Context) error {
	for shard := range c.sharder.ShardCount() {
		key := c.sharder.StreamKey(shard)
		err := c.client.XGroupCreateMkStream(ctx, key, c.groupName, "0").Err()
		if err != nil && !isBusyGroupErr(err) {
			return fmt.Errorf("create consumer group %q on shard %d (%s): %w", c.groupName, shard, key, err)
		}
	}
	return nil
}

// PublishBatch pipelines all XADD commands in a single round-trip and returns per-item errors
// so cmd/relay can commit succeeded outbox rows while leaving OOM/failed rows durable in PostgreSQL.
func (c *StreamClient) PublishBatch(ctx context.Context, items []domain.StreamEnvelope) []error {
	errs := make([]error, len(items))
	if len(items) == 0 {
		return errs
	}

	pipe := c.client.Pipeline()
	cmds := make([]*goredis.StringCmd, len(items))

	for i, env := range items {
		shard := c.sharder.ShardForEndpoint(env.EndpointID)
		enqueuedMS := env.EnqueuedAt.UTC().UnixMilli()
		if env.EnqueuedAt.IsZero() {
			enqueuedMS = time.Now().UTC().UnixMilli()
		}
		cmds[i] = pipe.XAdd(ctx, &goredis.XAddArgs{
			Stream: c.sharder.StreamKey(shard),
			ID:     "*",
			Values: map[string]any{
				fieldDeliveryID:   env.DeliveryID.String(),
				fieldTenantID:     env.TenantID.String(),
				fieldEndpointID:   env.EndpointID.String(),
				fieldEventID:      env.EventID.String(),
				fieldEventType:    env.EventType,
				fieldPayload:      string(env.Payload),
				fieldAttempt:      strconv.Itoa(env.Attempt),
				fieldDeferral:     strconv.Itoa(env.Deferral),
				fieldTraceContext: env.TraceContext,
				fieldEnqueuedAt:   strconv.FormatInt(enqueuedMS, 10),
			},
		})
	}

	_, execErr := pipe.Exec(ctx)
	for i, cmd := range cmds {
		if cmdErr := cmd.Err(); cmdErr != nil {
			errs[i] = cmdErr
		} else if execErr != nil && cmd.Val() == "" {
			errs[i] = execErr
		}
	}
	return errs
}

// ReadGroup reads up to perShardCount messages per shard in a single rotating XREADGROUP call.
// Rotating the starting shard prevents a noisy shard from starving quieter shards.
func (c *StreamClient) ReadGroup(ctx context.Context, consumer string, perShardCount int64, block time.Duration) ([]domain.StreamMessage, error) {
	if perShardCount <= 0 {
		perShardCount = 2
	}

	shardCount := c.sharder.ShardCount()
	start := int(c.rotateOffset.Add(1)-1) % shardCount //nolint:gosec // modulo by small positive shardCount

	streamsArg := make([]string, shardCount*2)
	for i := range shardCount {
		shard := (start + i) % shardCount
		streamsArg[i] = c.sharder.StreamKey(shard)
		streamsArg[shardCount+i] = ">"
	}

	res, err := c.client.XReadGroup(ctx, &goredis.XReadGroupArgs{
		Group:    c.groupName,
		Consumer: consumer,
		Streams:  streamsArg,
		Count:    perShardCount,
		Block:    block,
	}).Result()
	if err != nil {
		if errors.Is(err, goredis.Nil) {
			return nil, nil
		}
		if isNoGroupErr(err) {
			if ensureErr := c.EnsureGroups(ctx); ensureErr != nil {
				return nil, fmt.Errorf("self-heal missing consumer group: %w", ensureErr)
			}
			return nil, nil
		}
		return nil, fmt.Errorf("xreadgroup: %w", err)
	}

	out := make([]domain.StreamMessage, 0, len(res)*int(perShardCount))
	for _, stream := range res {
		shard := c.shardKeyMap[stream.Stream]
		for _, msg := range stream.Messages {
			out = append(out, domain.StreamMessage{
				Shard:       shard,
				StreamMsgID: msg.ID,
				Envelope:    parseEnvelope(msg.Values),
			})
		}
	}
	return out, nil
}

// AckAndDelete pipelines XACK followed by XDEL so stream memory remains bounded to in-flight messages.
func (c *StreamClient) AckAndDelete(ctx context.Context, shard int, msgIDs ...string) error {
	if len(msgIDs) == 0 {
		return nil
	}
	key := c.sharder.StreamKey(shard)
	pipe := c.client.Pipeline()
	pipe.XAck(ctx, key, c.groupName, msgIDs...)
	pipe.XDel(ctx, key, msgIDs...)
	if _, err := pipe.Exec(ctx); err != nil {
		return fmt.Errorf("xack+xdel on shard %d: %w", shard, err)
	}
	return nil
}

// ClaimStale reclaims idle pending messages from dead consumers using XAUTOCLAIM,
// then pipelines XPENDING for claimed IDs to extract exact delivery counts and isolate poison pills.
func (c *StreamClient) ClaimStale(ctx context.Context, shard int, consumer string, minIdle time.Duration, count int64, maxReclaims int64) (domain.ClaimResult, error) {
	if count <= 0 {
		count = 20
	}
	key := c.sharder.StreamKey(shard)

	msgs, _, err := c.client.XAutoClaim(ctx, &goredis.XAutoClaimArgs{
		Stream:   key,
		Group:    c.groupName,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    "0-0",
		Count:    count,
	}).Result()
	if err != nil {
		if isNoGroupErr(err) {
			if ensureErr := c.EnsureGroups(ctx); ensureErr != nil {
				return domain.ClaimResult{}, ensureErr
			}
			return domain.ClaimResult{}, nil
		}
		return domain.ClaimResult{}, fmt.Errorf("xautoclaim shard %d: %w", shard, err)
	}
	if len(msgs) == 0 {
		return domain.ClaimResult{}, nil
	}

	// Fetch exact RetryCount for each reclaimed ID in a single pipeline round-trip.
	pipe := c.client.Pipeline()
	pendCmds := make([]*goredis.XPendingExtCmd, len(msgs))
	for i, m := range msgs {
		pendCmds[i] = pipe.XPendingExt(ctx, &goredis.XPendingExtArgs{
			Stream: key,
			Group:  c.groupName,
			Start:  m.ID,
			End:    m.ID,
			Count:  1,
		})
	}
	if _, err = pipe.Exec(ctx); err != nil && !errors.Is(err, goredis.Nil) {
		return domain.ClaimResult{}, fmt.Errorf("xpending reclaimed ids on shard %d: %w", shard, err)
	}

	result := domain.ClaimResult{
		Messages:    make([]domain.StreamMessage, 0, len(msgs)),
		PoisonPills: make([]domain.PoisonPillMessage, 0),
	}
	for i, m := range msgs {
		sm := domain.StreamMessage{
			Shard:       shard,
			StreamMsgID: m.ID,
			Envelope:    parseEnvelope(m.Values),
		}

		var deliveryCount int64 = 1
		if entries, pErr := pendCmds[i].Result(); pErr == nil && len(entries) > 0 {
			deliveryCount = entries[0].RetryCount
		}

		if maxReclaims > 0 && deliveryCount > maxReclaims {
			result.PoisonPills = append(result.PoisonPills, domain.PoisonPillMessage{
				Message:       sm,
				DeliveryCount: deliveryCount,
			})
		} else {
			result.Messages = append(result.Messages, sm)
		}
	}

	return result, nil
}

// PendingSummary aggregates the total pending entry list (PEL) count across all shards.
func (c *StreamClient) PendingSummary(ctx context.Context) (int64, error) {
	shardCount := c.sharder.ShardCount()
	pipe := c.client.Pipeline()
	cmds := make([]*goredis.XPendingCmd, shardCount)
	for shard := range shardCount {
		cmds[shard] = pipe.XPending(ctx, c.sharder.StreamKey(shard), c.groupName)
	}
	_, execErr := pipe.Exec(ctx)

	var total int64
	for shard, cmd := range cmds {
		p, err := cmd.Result()
		if err != nil {
			if isNoGroupErr(err) {
				continue
			}
			return 0, fmt.Errorf("xpending summary shard %d: %w", shard, err)
		}
		total += p.Count
	}
	if execErr != nil && !isNoGroupErr(execErr) {
		return 0, execErr
	}
	return total, nil
}

func parseEnvelope(values map[string]any) domain.StreamEnvelope {
	attempt, _ := strconv.Atoi(stringVal(values[fieldAttempt]))
	deferral, _ := strconv.Atoi(stringVal(values[fieldDeferral]))
	enqueuedMS, _ := strconv.ParseInt(stringVal(values[fieldEnqueuedAt]), 10, 64)

	var enqueuedAt time.Time
	if enqueuedMS > 0 {
		enqueuedAt = time.UnixMilli(enqueuedMS).UTC()
	}

	var payload []byte
	if rawPayload := stringVal(values[fieldPayload]); rawPayload != "" {
		payload = []byte(rawPayload)
	}

	return domain.StreamEnvelope{
		DeliveryID:   domain.DeliveryID(stringVal(values[fieldDeliveryID])),
		TenantID:     domain.TenantID(stringVal(values[fieldTenantID])),
		EndpointID:   domain.EndpointID(stringVal(values[fieldEndpointID])),
		EventID:      domain.EventID(stringVal(values[fieldEventID])),
		EventType:    stringVal(values[fieldEventType]),
		Payload:      payload,
		Attempt:      attempt,
		Deferral:     deferral,
		TraceContext: stringVal(values[fieldTraceContext]),
		EnqueuedAt:   enqueuedAt,
	}
}

func stringVal(v any) string {
	if s, ok := v.(string); ok {
		return s
	}
	return ""
}

func isBusyGroupErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "BUSYGROUP")
}

func isNoGroupErr(err error) bool {
	return err != nil && strings.Contains(err.Error(), "NOGROUP")
}
