package controlplane

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/ports"
)

const (
	defaultListLimit        = 50
	maxListLimit            = 100
	defaultReplayBatchLimit = 100
	maxReplayBatchLimit     = 500
	defaultAttemptsLimit    = 50
	signingSecretPrefix     = "whsec_"
)

// Service orchestrates tenant management, endpoint CRUD, zero-downtime secret rotation, and DLQ operations.
type Service struct {
	tx                ports.TxManager
	tenants           ports.TenantRepository
	endpoints         ports.EndpointRepository
	deliveries        ports.DeliveryRepository
	outbox            ports.OutboxRepository
	cipher            ports.SecretCipher
	configBus         ports.ConfigInvalidator
	clock             ports.Clock
	idGen             ports.IDGenerator
	log               *slog.Logger
	allowInsecureHTTP bool
	deliveryTTL       time.Duration
}

// Config configures the control plane service.
type Config struct {
	Tx                ports.TxManager
	Tenants           ports.TenantRepository
	Endpoints         ports.EndpointRepository
	Deliveries        ports.DeliveryRepository
	Outbox            ports.OutboxRepository
	Cipher            ports.SecretCipher
	ConfigBus         ports.ConfigInvalidator
	Clock             ports.Clock
	IDGen             ports.IDGenerator
	Logger            *slog.Logger
	AllowInsecureHTTP bool
	DeliveryTTL       time.Duration
}

func NewService(cfg Config) *Service {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	dlvTTL := cfg.DeliveryTTL
	if dlvTTL <= 0 {
		dlvTTL = domain.DefaultDeliveryTTL
	}
	return &Service{
		tx:                cfg.Tx,
		tenants:           cfg.Tenants,
		endpoints:         cfg.Endpoints,
		deliveries:        cfg.Deliveries,
		outbox:            cfg.Outbox,
		cipher:            cfg.Cipher,
		configBus:         cfg.ConfigBus,
		clock:             cfg.Clock,
		idGen:             cfg.IDGen,
		log:               log,
		allowInsecureHTTP: cfg.AllowInsecureHTTP,
		deliveryTTL:       dlvTTL,
	}
}

// CreatedTenant holds the created tenant plus its raw API key (returned once).
type CreatedTenant struct {
	Tenant    domain.Tenant
	RawAPIKey string
}

// CreateTenant provisions a new tenant and generates a high-entropy API key.
func (s *Service) CreateTenant(ctx context.Context, name string) (CreatedTenant, error) {
	if err := domain.ValidateTenantName(name); err != nil {
		return CreatedTenant{}, err
	}

	rawID, err := s.idGen.New()
	if err != nil {
		return CreatedTenant{}, domain.Internal("generate tenant id", err)
	}

	prefixRand, err := randomHex(8)
	if err != nil {
		return CreatedTenant{}, domain.Internal("generate api key prefix", err)
	}
	secretRand, err := randomHex(24)
	if err != nil {
		return CreatedTenant{}, domain.Internal("generate api key secret", err)
	}

	prefix := domain.APIKeyPrefixTag + prefixRand
	rawKey := prefix + "_" + secretRand
	sum := sha256.Sum256([]byte(rawKey))

	now := s.clock.Now().UTC()
	created, err := s.tenants.Create(ctx, domain.Tenant{
		ID:           domain.TenantID(rawID),
		Name:         strings.TrimSpace(name),
		APIKeyPrefix: prefix,
		APIKeyHash:   sum[:],
		Enabled:      true,
		CreatedAt:    now,
		UpdatedAt:    now,
	})
	if err != nil {
		return CreatedTenant{}, err
	}

	return CreatedTenant{Tenant: created, RawAPIKey: rawKey}, nil
}

// AuthenticateTenant verifies a raw Bearer API key in constant time.
func (s *Service) AuthenticateTenant(ctx context.Context, rawAPIKey string) (domain.Tenant, error) {
	trimmed := strings.TrimSpace(rawAPIKey)
	if !strings.HasPrefix(trimmed, domain.APIKeyPrefixTag) {
		return domain.Tenant{}, domain.Unauthorized("invalid api key format", nil)
	}
	lastUnderscore := strings.LastIndex(trimmed, "_")
	if lastUnderscore <= len(domain.APIKeyPrefixTag) || lastUnderscore >= len(trimmed)-1 {
		return domain.Tenant{}, domain.Unauthorized("invalid api key format", nil)
	}
	prefix := trimmed[:lastUnderscore]

	tenant, err := s.tenants.GetByAPIKeyPrefix(ctx, prefix)
	if err != nil {
		if domain.CodeOf(err) == domain.CodeNotFound {
			return domain.Tenant{}, domain.Unauthorized("invalid api key", nil)
		}
		return domain.Tenant{}, err
	}
	if !tenant.Enabled {
		return domain.Tenant{}, domain.Unauthorized("tenant account is disabled", nil)
	}

	sum := sha256.Sum256([]byte(trimmed))
	if len(tenant.APIKeyHash) != len(sum) || subtle.ConstantTimeCompare(sum[:], tenant.APIKeyHash) != 1 {
		return domain.Tenant{}, domain.Unauthorized("invalid api key", nil)
	}

	return tenant, nil
}

// CreateEndpointInput defines fields for creating a webhook endpoint.
type CreateEndpointInput struct {
	TenantID       domain.TenantID
	URL            string
	Description    string
	EventTypes     []string
	RateLimitRPS   *int
	RateLimitBurst *int
	MaxConcurrency *int
	TimeoutMS      *int
	MaxAttempts    *int
	Enabled        *bool
}

// CreatedEndpoint wraps the stored endpoint with the raw signing secret shown once.
type CreatedEndpoint struct {
	Endpoint      domain.Endpoint
	SigningSecret string
}

// CreateEndpoint registers a webhook target with an encrypted 256-bit HMAC signing secret.
func (s *Service) CreateEndpoint(ctx context.Context, in CreateEndpointInput) (CreatedEndpoint, error) {
	if err := domain.ValidateEndpointURL(in.URL, s.allowInsecureHTTP); err != nil {
		return CreatedEndpoint{}, err
	}
	desc := strings.TrimSpace(in.Description)
	if len(desc) > domain.MaxEndpointDescLen {
		return CreatedEndpoint{}, domain.InvalidInput("description exceeds maximum length of 512 characters", nil)
	}
	eventTypes, err := domain.ValidateSubscriptionPatterns(in.EventTypes)
	if err != nil {
		return CreatedEndpoint{}, err
	}

	limits := domain.EndpointLimits{
		RateLimitRPS:   intOrDefault(in.RateLimitRPS, domain.DefaultRateLimitRPS),
		RateLimitBurst: intOrDefault(in.RateLimitBurst, domain.DefaultRateLimitBurst),
		MaxConcurrency: intOrDefault(in.MaxConcurrency, domain.DefaultMaxConcurrency),
		TimeoutMS:      intOrDefault(in.TimeoutMS, domain.DefaultTimeoutMS),
		MaxAttempts:    intOrDefault(in.MaxAttempts, domain.DefaultMaxAttempts),
	}
	if err = limits.Validate(); err != nil {
		return CreatedEndpoint{}, err
	}

	enabled := true
	if in.Enabled != nil {
		enabled = *in.Enabled
	}

	rawID, err := s.idGen.New()
	if err != nil {
		return CreatedEndpoint{}, domain.Internal("generate endpoint id", err)
	}
	rawSecret, encSecret, err := s.generateEncryptedSecret()
	if err != nil {
		return CreatedEndpoint{}, err
	}

	now := s.clock.Now().UTC()
	ep, err := s.endpoints.Create(ctx, domain.Endpoint{
		ID:               domain.EndpointID(rawID),
		TenantID:         in.TenantID,
		URL:              strings.TrimSpace(in.URL),
		Description:      desc,
		EventTypes:       eventTypes,
		SigningSecretEnc: encSecret,
		RateLimitRPS:     limits.RateLimitRPS,
		RateLimitBurst:   limits.RateLimitBurst,
		MaxConcurrency:   limits.MaxConcurrency,
		TimeoutMS:        limits.TimeoutMS,
		MaxAttempts:      limits.MaxAttempts,
		Enabled:          enabled,
		CreatedAt:        now,
		UpdatedAt:        now,
	})
	if err != nil {
		return CreatedEndpoint{}, err
	}

	return CreatedEndpoint{Endpoint: ep, SigningSecret: rawSecret}, nil
}

func (s *Service) GetEndpoint(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID) (domain.Endpoint, error) {
	return s.endpoints.GetByID(ctx, tenantID, id)
}

func (s *Service) ListEndpoints(ctx context.Context, tenantID domain.TenantID, cursor *domain.EndpointID, limit int) ([]domain.Endpoint, *domain.EndpointID, error) {
	lim := clampLimit(limit, defaultListLimit, maxListLimit)
	// Fetch limit+1 to determine if a next page exists.
	rows, err := s.endpoints.List(ctx, tenantID, cursor, lim+1)
	if err != nil {
		return nil, nil, err
	}

	var nextCursor *domain.EndpointID
	if len(rows) > lim {
		rows = rows[:lim]
		lastID := rows[len(rows)-1].ID
		nextCursor = &lastID
	}
	return rows, nextCursor, nil
}

// UpdateEndpointInput supports partial PATCH updates on an endpoint.
type UpdateEndpointInput struct {
	TenantID       domain.TenantID
	ID             domain.EndpointID
	URL            *string
	Description    *string
	EventTypes     *[]string
	RateLimitRPS   *int
	RateLimitBurst *int
	MaxConcurrency *int
	TimeoutMS      *int
	MaxAttempts    *int
	Enabled        *bool
}

// UpdateEndpoint applies validated partial updates and broadcasts a Pub/Sub cache invalidation.
func (s *Service) UpdateEndpoint(ctx context.Context, in UpdateEndpointInput) (domain.Endpoint, error) {
	existing, err := s.endpoints.GetByID(ctx, in.TenantID, in.ID)
	if err != nil {
		return domain.Endpoint{}, err
	}

	if in.URL != nil {
		if err = domain.ValidateEndpointURL(*in.URL, s.allowInsecureHTTP); err != nil {
			return domain.Endpoint{}, err
		}
		existing.URL = strings.TrimSpace(*in.URL)
	}
	if in.Description != nil {
		desc := strings.TrimSpace(*in.Description)
		if len(desc) > domain.MaxEndpointDescLen {
			return domain.Endpoint{}, domain.InvalidInput("description exceeds maximum length of 512 characters", nil)
		}
		existing.Description = desc
	}
	if in.EventTypes != nil {
		patterns, pErr := domain.ValidateSubscriptionPatterns(*in.EventTypes)
		if pErr != nil {
			return domain.Endpoint{}, pErr
		}
		existing.EventTypes = patterns
	}
	if in.RateLimitRPS != nil {
		existing.RateLimitRPS = *in.RateLimitRPS
	}
	if in.RateLimitBurst != nil {
		existing.RateLimitBurst = *in.RateLimitBurst
	}
	if in.MaxConcurrency != nil {
		existing.MaxConcurrency = *in.MaxConcurrency
	}
	if in.TimeoutMS != nil {
		existing.TimeoutMS = *in.TimeoutMS
	}
	if in.MaxAttempts != nil {
		existing.MaxAttempts = *in.MaxAttempts
	}
	if in.Enabled != nil {
		existing.Enabled = *in.Enabled
	}

	limits := domain.EndpointLimits{
		RateLimitRPS:   existing.RateLimitRPS,
		RateLimitBurst: existing.RateLimitBurst,
		MaxConcurrency: existing.MaxConcurrency,
		TimeoutMS:      existing.TimeoutMS,
		MaxAttempts:    existing.MaxAttempts,
	}
	if err = limits.Validate(); err != nil {
		return domain.Endpoint{}, err
	}

	existing.UpdatedAt = s.clock.Now().UTC()
	updated, err := s.endpoints.Update(ctx, existing)
	if err != nil {
		return domain.Endpoint{}, err
	}

	s.publishInvalidation(ctx, updated.ID)
	return updated, nil
}

// DeleteEndpoint removes an endpoint and invalidates worker caches.
func (s *Service) DeleteEndpoint(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID) error {
	if err := s.endpoints.Delete(ctx, tenantID, id); err != nil {
		return err
	}
	s.publishInvalidation(ctx, id)
	return nil
}

// RotatedSecret holds the newly active signing secret and old secret expiration timestamp.
type RotatedSecret struct {
	Endpoint                domain.Endpoint
	NewSigningSecret        string
	PreviousSecretExpiresAt time.Time
}

// RotateEndpointSecret performs zero-downtime secret rotation with dual-signing grace period.
func (s *Service) RotateEndpointSecret(ctx context.Context, tenantID domain.TenantID, id domain.EndpointID, gracePeriod time.Duration) (RotatedSecret, error) {
	if gracePeriod == 0 {
		gracePeriod = domain.DefaultRotationGrace
	}
	if gracePeriod < domain.MinRotationGrace || gracePeriod > domain.MaxRotationGrace {
		return RotatedSecret{}, domain.InvalidInput(
			fmt.Sprintf("grace_period must be between %s and %s", domain.MinRotationGrace, domain.MaxRotationGrace),
			nil,
		)
	}

	rawSecret, encSecret, err := s.generateEncryptedSecret()
	if err != nil {
		return RotatedSecret{}, err
	}

	now := s.clock.Now().UTC()
	prevExpiresAt := now.Add(gracePeriod)

	updated, err := s.endpoints.RotateSecret(ctx, tenantID, id, encSecret, prevExpiresAt, now)
	if err != nil {
		return RotatedSecret{}, err
	}

	s.publishInvalidation(ctx, updated.ID)
	return RotatedSecret{
		Endpoint:                updated,
		NewSigningSecret:        rawSecret,
		PreviousSecretExpiresAt: prevExpiresAt,
	}, nil
}

// DeliveryDetails aggregates a delivery record with its attempt audit log.
type DeliveryDetails struct {
	Delivery domain.Delivery
	Attempts []domain.DeliveryAttempt
}

func (s *Service) GetDeliveryWithAttempts(ctx context.Context, tenantID domain.TenantID, id domain.DeliveryID) (DeliveryDetails, error) {
	dlv, err := s.deliveries.GetByID(ctx, tenantID, id)
	if err != nil {
		return DeliveryDetails{}, err
	}
	attempts, err := s.deliveries.ListAttempts(ctx, tenantID, id, defaultAttemptsLimit)
	if err != nil {
		return DeliveryDetails{}, err
	}
	return DeliveryDetails{Delivery: dlv, Attempts: attempts}, nil
}

func (s *Service) ListDLQ(ctx context.Context, tenantID domain.TenantID, endpointID *domain.EndpointID, cursor *domain.DeliveryID, limit int) ([]domain.Delivery, *domain.DeliveryID, error) {
	lim := clampLimit(limit, defaultListLimit, maxListLimit)
	rows, err := s.deliveries.ListDLQ(ctx, tenantID, endpointID, cursor, lim+1)
	if err != nil {
		return nil, nil, err
	}

	var nextCursor *domain.DeliveryID
	if len(rows) > lim {
		rows = rows[:lim]
		lastID := rows[len(rows)-1].ID
		nextCursor = &lastID
	}
	return rows, nextCursor, nil
}

// ReplayDLQDelivery atomically moves a single DLQ delivery back to pending and enqueues an outbox row.
func (s *Service) ReplayDLQDelivery(ctx context.Context, tenantID domain.TenantID, id domain.DeliveryID) (domain.ReplayedDelivery, error) {
	var replayed domain.ReplayedDelivery

	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		now := s.clock.Now().UTC()
		expiresAt := now.Add(s.deliveryTTL)

		r, ok, repErr := s.deliveries.ReplayOneAtomic(txCtx, tenantID, id, now, expiresAt)
		if repErr != nil {
			return repErr
		}
		if !ok {
			// Disambiguate 404 Not Found vs 409 Conflict (already replayed or not in DLQ).
			if _, getErr := s.deliveries.GetByID(txCtx, tenantID, id); getErr != nil {
				return getErr
			}
			return domain.Conflict("delivery is not in DLQ state", nil)
		}

		msg := domain.OutboxMessage{
			DeliveryID:   r.DeliveryID,
			EndpointID:   r.EndpointID,
			EventID:      r.EventID,
			TraceContext: r.TraceContext,
			CreatedAt:    now,
		}
		if outErr := s.outbox.CreateBatch(txCtx, []domain.OutboxMessage{msg}); outErr != nil {
			return outErr
		}
		replayed = r
		return nil
	})
	if err != nil {
		return domain.ReplayedDelivery{}, err
	}
	return replayed, nil
}

// ReplayDLQBatch atomically replays up to limit DLQ deliveries (optionally filtered by endpoint_id).
func (s *Service) ReplayDLQBatch(ctx context.Context, tenantID domain.TenantID, endpointID *domain.EndpointID, limit int) ([]domain.ReplayedDelivery, error) {
	lim := clampLimit(limit, defaultReplayBatchLimit, maxReplayBatchLimit)
	var replayed []domain.ReplayedDelivery

	err := s.tx.WithinTx(ctx, func(txCtx context.Context) error {
		now := s.clock.Now().UTC()
		expiresAt := now.Add(s.deliveryTTL)

		rows, repErr := s.deliveries.ReplayBatchAtomic(txCtx, tenantID, endpointID, lim, now, expiresAt)
		if repErr != nil {
			return repErr
		}
		if len(rows) == 0 {
			replayed = []domain.ReplayedDelivery{}
			return nil
		}

		msgs := make([]domain.OutboxMessage, 0, len(rows))
		for _, r := range rows {
			msgs = append(msgs, domain.OutboxMessage{
				DeliveryID:   r.DeliveryID,
				EndpointID:   r.EndpointID,
				EventID:      r.EventID,
				TraceContext: r.TraceContext,
				CreatedAt:    now,
			})
		}
		if outErr := s.outbox.CreateBatch(txCtx, msgs); outErr != nil {
			return outErr
		}
		replayed = rows
		return nil
	})
	if err != nil {
		return nil, err
	}
	return replayed, nil
}

func (s *Service) generateEncryptedSecret() (raw string, enc []byte, err error) {
	if s.cipher == nil {
		return "", nil, domain.Internal("secret cipher is not configured", errors.New("nil cipher"))
	}
	hexBytes, err := randomHex(32)
	if err != nil {
		return "", nil, domain.Internal("generate signing secret", err)
	}
	raw = signingSecretPrefix + hexBytes
	enc, err = s.cipher.Encrypt([]byte(raw))
	if err != nil {
		return "", nil, domain.Internal("encrypt signing secret", err)
	}
	return raw, enc, nil
}

func (s *Service) publishInvalidation(ctx context.Context, endpointID domain.EndpointID) {
	if s.configBus == nil {
		return
	}
	if err := s.configBus.InvalidateEndpoint(ctx, endpointID); err != nil {
		s.log.WarnContext(ctx, "failed to publish endpoint invalidation; worker TTL safety net active",
			slog.String("endpoint_id", endpointID.String()),
			slog.Any("error", err),
		)
	}
}

func randomHex(numBytes int) (string, error) {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func intOrDefault(p *int, def int) int {
	if p == nil {
		return def
	}
	return *p
}

func clampLimit(limit, def, maxVal int) int {
	if limit <= 0 {
		return def
	}
	if limit > maxVal {
		return maxVal
	}
	return limit
}
