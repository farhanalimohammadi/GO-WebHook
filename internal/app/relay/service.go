package relay

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/ports"
)

const (
	initialErrorBackoff = 100 * time.Millisecond
	maxErrorBackoff     = 2 * time.Second
)

// BatchResult summarizes one transactional outbox relay cycle.
type BatchResult struct {
	Claimed   int
	Published int
	Failed    int
}

// Config configures the Outbox Relay service.
type Config struct {
	Tx             ports.TxManager
	Outbox         ports.OutboxRelayRepository
	Producer       ports.StreamProducer
	Clock          ports.Clock
	Logger         *slog.Logger
	BatchSize      int
	MinPollWait    time.Duration
	MaxPollWait    time.Duration
	PublishTimeout time.Duration
}

// Service polls PostgreSQL outbox_messages using FOR UPDATE SKIP LOCKED and publishes
// delivery envelopes onto Sharded Redis Streams with partial-OOM resilience and adaptive backoff.
type Service struct {
	tx             ports.TxManager
	outbox         ports.OutboxRelayRepository
	producer       ports.StreamProducer
	clock          ports.Clock
	log            *slog.Logger
	batchSize      int
	minPollWait    time.Duration
	maxPollWait    time.Duration
	publishTimeout time.Duration
}

func NewService(cfg Config) *Service {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = 100
	}
	minWait := cfg.MinPollWait
	if minWait <= 0 {
		minWait = 10 * time.Millisecond
	}
	maxWait := cfg.MaxPollWait
	if maxWait < minWait {
		maxWait = 250 * time.Millisecond
	}
	pubTimeout := cfg.PublishTimeout
	if pubTimeout <= 0 {
		pubTimeout = 1500 * time.Millisecond
	}

	return &Service{
		tx:             cfg.Tx,
		outbox:         cfg.Outbox,
		producer:       cfg.Producer,
		clock:          cfg.Clock,
		log:            log,
		batchSize:      batchSize,
		minPollWait:    minWait,
		maxPollWait:    maxWait,
		publishTimeout: pubTimeout,
	}
}

// ProcessBatch claims up to BatchSize outbox rows inside a short ACID transaction, pipelines
// XADD onto Redis Streams with PublishTimeout, and deletes only the successfully published IDs.
// Partial failures (e.g. Redis maxmemory noeviction OOM) commit succeeded IDs while preserving
// failed rows durably in PostgreSQL and returning an error so the loop backs off.
func (s *Service) ProcessBatch(ctx context.Context) (BatchResult, error) {
	var (
		res          BatchResult
		publishErrs  []error
		totalPublish int
	)

	txErr := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		items, err := s.outbox.ClaimBatch(txCtx, s.batchSize)
		if err != nil {
			return err
		}
		res.Claimed = len(items)
		if len(items) == 0 {
			return nil
		}

		now := s.clock.Now().UTC()
		envelopes := make([]domain.StreamEnvelope, len(items))
		for i, item := range items {
			envelopes[i] = domain.StreamEnvelope{
				DeliveryID:   item.DeliveryID,
				TenantID:     item.TenantID,
				EndpointID:   item.EndpointID,
				EventID:      item.EventID,
				EventType:    item.EventType,
				Payload:      item.Payload,
				Attempt:      0,
				Deferral:     0,
				TraceContext: item.TraceContext,
				EnqueuedAt:   now,
			}
		}

		pubCtx, cancelPub := context.WithTimeout(txCtx, s.publishTimeout)
		perItemErrs := s.producer.PublishBatch(pubCtx, envelopes)
		cancelPub()

		succeededIDs := make([]int64, 0, len(items))
		for i, item := range items {
			var itemErr error
			if i < len(perItemErrs) {
				itemErr = perItemErrs[i]
			} else {
				itemErr = errors.New("missing publish result")
			}
			if itemErr != nil {
				res.Failed++
				publishErrs = append(publishErrs, itemErr)
				continue
			}
			succeededIDs = append(succeededIDs, item.OutboxID)
		}

		totalPublish = len(succeededIDs)
		if totalPublish == 0 {
			// Nothing landed in Redis: roll back immediately so all rows remain in outbox_messages.
			return fmt.Errorf("publish outbox batch (%d items) failed: %w", len(items), errors.Join(publishErrs...))
		}

		if err = s.outbox.DeleteByIDs(txCtx, succeededIDs); err != nil {
			return err
		}
		res.Published = totalPublish
		return nil
	})
	if txErr != nil {
		return res, txErr
	}

	if res.Failed > 0 {
		return res, fmt.Errorf("partial outbox publish: %d succeeded, %d failed: %w", res.Published, res.Failed, errors.Join(publishErrs...))
	}
	return res, nil
}

// Run executes the adaptive polling loop until intakeCtx is canceled.
// Each in-flight ProcessBatch executes under workCtx so SIGTERM drains cleanly without mid-TX aborts.
func (s *Service) Run(intakeCtx context.Context, workCtx context.Context) error {
	idleWait := s.minPollWait
	errWait := initialErrorBackoff

	for {
		select {
		case <-intakeCtx.Done():
			return nil
		default:
		}

		batchCtx, cancelBatch := context.WithTimeout(workCtx, s.publishTimeout+5*time.Second)
		res, err := s.ProcessBatch(batchCtx)
		cancelBatch()

		if err != nil {
			if intakeCtx.Err() != nil && errors.Is(err, context.Canceled) {
				return err
			}
			s.log.ErrorContext(workCtx, "outbox relay batch error",
				slog.Int("claimed", res.Claimed),
				slog.Int("published", res.Published),
				slog.Int("failed", res.Failed),
				slog.Duration("backoff", errWait),
				slog.Any("error", err),
			)
			if !sleepCtx(intakeCtx, applyJitter(errWait)) {
				return nil
			}
			errWait = min(errWait*2, maxErrorBackoff)
			continue
		}

		errWait = initialErrorBackoff

		switch {
		case res.Claimed == s.batchSize:
			// Full batch indicates backlog: poll next batch immediately with zero sleep.
			idleWait = s.minPollWait
		case res.Claimed > 0:
			// Partial batch: short rest before checking again.
			idleWait = s.minPollWait
			if !sleepCtx(intakeCtx, applyJitter(idleWait)) {
				return nil
			}
		default:
			// Empty outbox: exponential adaptive idle backoff up to MaxPollWait.
			if !sleepCtx(intakeCtx, applyJitter(idleWait)) {
				return nil
			}
			idleWait = min(idleWait*2, s.maxPollWait)
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		return ctx.Err() == nil
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// applyJitter adds +/-10% jitter using crypto/rand so concurrent relay replicas do not poll in lockstep.
func applyJitter(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	var b [1]byte
	if _, err := rand.Read(b[:]); err != nil {
		return d
	}
	// Map byte [0..255] to [-10%..+10%].
	delta := (int64(b[0]) - 128) * int64(d) / 1280
	res := d + time.Duration(delta)
	if res < time.Millisecond {
		return time.Millisecond
	}
	return res
}
