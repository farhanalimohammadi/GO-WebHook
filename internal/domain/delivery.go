package domain

import "time"

// DeliveryStatus tracks the authoritative lifecycle of a per-endpoint webhook delivery.
type DeliveryStatus string

const (
	DeliveryStatusPending   DeliveryStatus = "pending"
	DeliveryStatusRetrying  DeliveryStatus = "retrying"
	DeliveryStatusSucceeded DeliveryStatus = "succeeded"
	DeliveryStatusDLQ       DeliveryStatus = "dlq"
)

const DefaultDeliveryTTL = 24 * time.Hour

// Delivery is the authoritative state record for delivering one Event to one Endpoint.
type Delivery struct {
	ID             DeliveryID
	TenantID       TenantID
	EventID        EventID
	EndpointID     EndpointID
	Status         DeliveryStatus
	AttemptCount   int
	DeferralCount  int
	ScheduledAt    time.Time
	ExpiresAt      time.Time
	LastStatusCode *int
	LastError      *string
	TraceContext   string
	CreatedAt      time.Time
	UpdatedAt      time.Time
	CompletedAt    *time.Time
}

// DeliveryAttempt is an immutable audit record stored in the monthly-partitioned delivery_attempts table.
type DeliveryAttempt struct {
	ID              AttemptID
	DeliveryID      DeliveryID
	TenantID        TenantID
	EndpointID      EndpointID
	AttemptNumber   int
	HTTPStatusCode  *int
	LatencyMS       int
	ResponseSnippet *string
	ErrorMessage    *string
	CreatedAt       time.Time
}

// OutboxMessage is a lightweight row written atomically with Event and Delivery for cmd/relay.
type OutboxMessage struct {
	ID           int64
	DeliveryID   DeliveryID
	EndpointID   EndpointID
	EventID      EventID
	TraceContext string
	CreatedAt    time.Time
}

// ReplayedDelivery contains the routing metadata returned by an atomic DLQ replay update.
type ReplayedDelivery struct {
	DeliveryID   DeliveryID
	EndpointID   EndpointID
	EventID      EventID
	TraceContext string
}
