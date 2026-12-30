package domain

import "time"

// OutboxBatchItem represents a claimed outbox row joined with its immutable event payload.
type OutboxBatchItem struct {
	OutboxID     int64
	DeliveryID   DeliveryID
	TenantID     TenantID
	EndpointID   EndpointID
	EventID      EventID
	EventType    string
	Payload      []byte
	TraceContext string
	CreatedAt    time.Time
}

// StreamEnvelope is the canonical wire format carried across sharded Redis Streams.
// Payload is populated on initial outbox publish (zero DB reads on happy path) and may be
// empty on retries/reconciliation so workers fall back to PostgreSQL when needed.
type StreamEnvelope struct {
	DeliveryID   DeliveryID
	TenantID     TenantID
	EndpointID   EndpointID
	EventID      EventID
	EventType    string
	Payload      []byte
	Attempt      int
	Deferral     int
	TraceContext string
	EnqueuedAt   time.Time
}

// StreamMessage represents a message read from a specific Redis Stream shard.
type StreamMessage struct {
	Shard       int
	StreamMsgID string
	Envelope    StreamEnvelope
}

// PoisonPillMessage is a reclaimed message whose delivery count exceeded the safe threshold.
type PoisonPillMessage struct {
	Message       StreamMessage
	DeliveryCount int64
}

// ClaimResult separates healthy reclaimed messages from poison pills during XAUTOCLAIM recovery.
type ClaimResult struct {
	Messages    []StreamMessage
	PoisonPills []PoisonPillMessage
}
