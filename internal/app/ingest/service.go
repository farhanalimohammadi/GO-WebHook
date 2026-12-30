package ingest

import (
	"bytes"
	"context"
	"log/slog"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/ports"
)

// Input captures a validated webhook ingestion request.
type Input struct {
	TenantID         domain.TenantID
	IdempotencyKey   string
	EventType        string
	Payload          []byte
	TargetEndpointID *domain.EndpointID
	TraceContext     string
}

// Output describes the ingestion result returned to the client.
type Output struct {
	EventID          domain.EventID
	DeliveriesQueued int
	IdempotentReplay bool
}

// Service orchestrates atomic event persistence, fan-out delivery creation, outbox insertion,
// and two-layer post-commit idempotency.
type Service struct {
	tx             ports.TxManager
	events         ports.EventRepository
	endpoints      ports.EndpointRepository
	deliveries     ports.DeliveryRepository
	outbox         ports.OutboxRepository
	idemCache      ports.IdempotencyCache
	clock          ports.Clock
	idGen          ports.IDGenerator
	log            *slog.Logger
	idempotencyTTL time.Duration
	deliveryTTL    time.Duration
}

// Config configures the ingestion service.
type Config struct {
	Tx             ports.TxManager
	Events         ports.EventRepository
	Endpoints      ports.EndpointRepository
	Deliveries     ports.DeliveryRepository
	Outbox         ports.OutboxRepository
	IdemCache      ports.IdempotencyCache
	Clock          ports.Clock
	IDGen          ports.IDGenerator
	Logger         *slog.Logger
	IdempotencyTTL time.Duration
	DeliveryTTL    time.Duration
}

func NewService(cfg Config) *Service {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	idemTTL := cfg.IdempotencyTTL
	if idemTTL <= 0 {
		idemTTL = 24 * time.Hour
	}
	dlvTTL := cfg.DeliveryTTL
	if dlvTTL <= 0 {
		dlvTTL = domain.DefaultDeliveryTTL
	}
	return &Service{
		tx:             cfg.Tx,
		events:         cfg.Events,
		endpoints:      cfg.Endpoints,
		deliveries:     cfg.Deliveries,
		outbox:         cfg.Outbox,
		idemCache:      cfg.IdemCache,
		clock:          cfg.Clock,
		idGen:          cfg.IDGen,
		log:            log,
		idempotencyTTL: idemTTL,
		deliveryTTL:    dlvTTL,
	}
}

// Ingest validates, deduplicates, and atomically records an event alongside its fan-out deliveries and outbox rows.
func (s *Service) Ingest(ctx context.Context, in Input) (Output, error) {
	if in.TenantID.IsEmpty() {
		return Output{}, domain.Unauthorized("missing authenticated tenant", nil)
	}
	if err := domain.ValidateIdempotencyKey(in.IdempotencyKey); err != nil {
		return Output{}, err
	}
	if err := domain.ValidateEventType(in.EventType); err != nil {
		return Output{}, err
	}
	compactPayload, payloadHash, err := domain.CanonicalizeAndHashPayload(in.Payload)
	if err != nil {
		return Output{}, err
	}
	if in.TargetEndpointID != nil && in.TargetEndpointID.IsEmpty() {
		return Output{}, domain.InvalidInput("endpoint_id must not be empty when provided", nil)
	}

	// Layer 1 (Fast Path): Post-commit Redis cache check.
	// On Redis error we intentionally fail-open to PostgreSQL so ingestion never breaks on a Redis blip.
	if s.idemCache != nil {
		cached, hit, cacheErr := s.idemCache.Get(ctx, in.TenantID, in.IdempotencyKey)
		if cacheErr != nil {
			s.log.WarnContext(ctx, "idempotency cache read failed; falling back to postgres",
				slog.Any("error", cacheErr),
			)
		} else if hit {
			if !bytes.Equal(cached.PayloadHash, payloadHash) {
				return Output{}, domain.Conflict("idempotency key was already used with a different payload", nil)
			}
			return Output{
				EventID:          cached.EventID,
				DeliveriesQueued: 0,
				IdempotentReplay: true,
			}, nil
		}
	}

	// Layer 2 (Authoritative): Atomic PostgreSQL transaction for Event + Deliveries + Outbox.
	var (
		out         Output
		cacheRecord ports.CachedEvent
		shouldCache bool
	)

	txErr := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		now := s.clock.Now().UTC()

		rawEventID, idErr := s.idGen.New()
		if idErr != nil {
			return domain.Internal("generate event id", idErr)
		}

		candidate := domain.Event{
			ID:             domain.EventID(rawEventID),
			TenantID:       in.TenantID,
			IdempotencyKey: in.IdempotencyKey,
			PayloadHash:    payloadHash,
			EventType:      in.EventType,
			Payload:        compactPayload,
			CreatedAt:      now,
		}

		created, inserted, insErr := s.events.InsertIfAbsent(txCtx, candidate)
		if insErr != nil {
			return insErr
		}

		if !inserted {
			// Concurrent request or cache miss for an already committed event.
			existing, getErr := s.events.GetByIdempotencyKey(txCtx, in.TenantID, in.IdempotencyKey)
			if getErr != nil {
				return getErr
			}
			if !bytes.Equal(existing.PayloadHash, payloadHash) {
				return domain.Conflict("idempotency key was already used with a different payload", nil)
			}
			out = Output{
				EventID:          existing.ID,
				DeliveriesQueued: 0,
				IdempotentReplay: true,
			}
			cacheRecord = ports.CachedEvent{
				EventID:     existing.ID,
				PayloadHash: existing.PayloadHash,
			}
			shouldCache = true
			return nil
		}

		targets, targetErr := s.resolveTargets(txCtx, in)
		if targetErr != nil {
			return targetErr
		}

		if len(targets) > 0 {
			deliveries := make([]domain.Delivery, 0, len(targets))
			outboxMsgs := make([]domain.OutboxMessage, 0, len(targets))
			expiresAt := now.Add(s.deliveryTTL)

			for _, ep := range targets {
				rawDlvID, dlvIDErr := s.idGen.New()
				if dlvIDErr != nil {
					return domain.Internal("generate delivery id", dlvIDErr)
				}
				dlvID := domain.DeliveryID(rawDlvID)
				deliveries = append(deliveries, domain.Delivery{
					ID:           dlvID,
					TenantID:     in.TenantID,
					EventID:      created.ID,
					EndpointID:   ep.ID,
					Status:       domain.DeliveryStatusPending,
					ScheduledAt:  now,
					ExpiresAt:    expiresAt,
					TraceContext: in.TraceContext,
					CreatedAt:    now,
					UpdatedAt:    now,
				})
				outboxMsgs = append(outboxMsgs, domain.OutboxMessage{
					DeliveryID:   dlvID,
					EndpointID:   ep.ID,
					EventID:      created.ID,
					TraceContext: in.TraceContext,
					CreatedAt:    now,
				})
			}

			if err := s.deliveries.CreateBatch(txCtx, deliveries); err != nil {
				return err
			}
			if err := s.outbox.CreateBatch(txCtx, outboxMsgs); err != nil {
				return err
			}
		}

		out = Output{
			EventID:          created.ID,
			DeliveriesQueued: len(targets),
			IdempotentReplay: false,
		}
		cacheRecord = ports.CachedEvent{
			EventID:     created.ID,
			PayloadHash: created.PayloadHash,
		}
		shouldCache = true
		return nil
	})
	if txErr != nil {
		return Output{}, txErr
	}

	// Populate Layer-1 Redis cache strictly AFTER PostgreSQL COMMIT.
	if shouldCache && s.idemCache != nil {
		if setErr := s.idemCache.Set(ctx, in.TenantID, in.IdempotencyKey, cacheRecord, s.idempotencyTTL); setErr != nil {
			s.log.WarnContext(ctx, "post-commit idempotency cache write failed",
				slog.String("event_id", out.EventID.String()),
				slog.Any("error", setErr),
			)
		}
	}

	return out, nil
}

func (s *Service) resolveTargets(ctx context.Context, in Input) ([]domain.Endpoint, error) {
	if in.TargetEndpointID != nil {
		ep, err := s.endpoints.GetByID(ctx, in.TenantID, *in.TargetEndpointID)
		if err != nil {
			return nil, err
		}
		if !ep.Enabled {
			return nil, domain.InvalidInput("target endpoint is disabled", nil)
		}
		return []domain.Endpoint{ep}, nil
	}

	patterns := domain.EventTypePatterns(in.EventType)
	return s.endpoints.FindSubscribed(ctx, in.TenantID, patterns)
}
