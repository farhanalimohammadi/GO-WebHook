package httpapi

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/controlplane"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

type endpointsHandler struct {
	cp  *controlplane.Service
	log *slog.Logger
}

type createEndpointRequest struct {
	URL            string   `json:"url"`
	Description    string   `json:"description"`
	EventTypes     []string `json:"event_types"`
	RateLimitRPS   *int     `json:"rate_limit_rps"`
	RateLimitBurst *int     `json:"rate_limit_burst"`
	MaxConcurrency *int     `json:"max_concurrency"`
	TimeoutMS      *int     `json:"timeout_ms"`
	MaxAttempts    *int     `json:"max_attempts"`
	Enabled        *bool    `json:"enabled"`
}

type updateEndpointRequest struct {
	URL            *string   `json:"url"`
	Description    *string   `json:"description"`
	EventTypes     *[]string `json:"event_types"`
	RateLimitRPS   *int      `json:"rate_limit_rps"`
	RateLimitBurst *int      `json:"rate_limit_burst"`
	MaxConcurrency *int      `json:"max_concurrency"`
	TimeoutMS      *int      `json:"timeout_ms"`
	MaxAttempts    *int      `json:"max_attempts"`
	Enabled        *bool     `json:"enabled"`
}

type endpointResponse struct {
	ID                      string     `json:"id"`
	URL                     string     `json:"url"`
	Description             string     `json:"description"`
	EventTypes              []string   `json:"event_types"`
	RateLimitRPS            int        `json:"rate_limit_rps"`
	RateLimitBurst          int        `json:"rate_limit_burst"`
	MaxConcurrency          int        `json:"max_concurrency"`
	TimeoutMS               int        `json:"timeout_ms"`
	MaxAttempts             int        `json:"max_attempts"`
	Enabled                 bool       `json:"enabled"`
	PreviousSecretExpiresAt *time.Time `json:"previous_secret_expires_at,omitempty"`
	CreatedAt               time.Time  `json:"created_at"`
	UpdatedAt               time.Time  `json:"updated_at"`
}

type createEndpointResponse struct {
	endpointResponse
	SigningSecret string `json:"signing_secret"`
}

type listEndpointsResponse struct {
	Items      []endpointResponse `json:"items"`
	NextCursor *string            `json:"next_cursor,omitempty"`
}

type rotateSecretRequest struct {
	GracePeriodSeconds int `json:"grace_period_seconds"`
}

type rotateSecretResponse struct {
	EndpointID              string    `json:"endpoint_id"`
	SigningSecret           string    `json:"signing_secret"`
	PreviousSecretExpiresAt time.Time `json:"previous_secret_expires_at"`
}

func toEndpointResponse(ep domain.Endpoint) endpointResponse {
	return endpointResponse{
		ID:                      ep.ID.String(),
		URL:                     ep.URL,
		Description:             ep.Description,
		EventTypes:              ep.EventTypes,
		RateLimitRPS:            ep.RateLimitRPS,
		RateLimitBurst:          ep.RateLimitBurst,
		MaxConcurrency:          ep.MaxConcurrency,
		TimeoutMS:               ep.TimeoutMS,
		MaxAttempts:             ep.MaxAttempts,
		Enabled:                 ep.Enabled,
		PreviousSecretExpiresAt: ep.PreviousSecretExpiresAt,
		CreatedAt:               ep.CreatedAt,
		UpdatedAt:               ep.UpdatedAt,
	}
}

func (h *endpointsHandler) create(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}

	var req createEndpointRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, h.log, err)
		return
	}

	created, err := h.cp.CreateEndpoint(r.Context(), controlplane.CreateEndpointInput{
		TenantID:       tenant.ID,
		URL:            req.URL,
		Description:    req.Description,
		EventTypes:     req.EventTypes,
		RateLimitRPS:   req.RateLimitRPS,
		RateLimitBurst: req.RateLimitBurst,
		MaxConcurrency: req.MaxConcurrency,
		TimeoutMS:      req.TimeoutMS,
		MaxAttempts:    req.MaxAttempts,
		Enabled:        req.Enabled,
	})
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	writeJSON(w, http.StatusCreated, createEndpointResponse{
		endpointResponse: toEndpointResponse(created.Endpoint),
		SigningSecret:    created.SigningSecret,
	})
}

func (h *endpointsHandler) getByID(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}
	id := domain.EndpointID(strings.TrimSpace(r.PathValue("id")))
	ep, err := h.cp.GetEndpoint(r.Context(), tenant.ID, id)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}
	writeJSON(w, http.StatusOK, toEndpointResponse(ep))
}

func (h *endpointsHandler) list(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}

	limit, err := parseLimitParam(r.URL.Query().Get("limit"))
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	var cursor *domain.EndpointID
	if rawCursor := strings.TrimSpace(r.URL.Query().Get("cursor")); rawCursor != "" {
		c := domain.EndpointID(rawCursor)
		cursor = &c
	}

	rows, nextCursor, err := h.cp.ListEndpoints(r.Context(), tenant.ID, cursor, limit)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	items := make([]endpointResponse, 0, len(rows))
	for _, ep := range rows {
		items = append(items, toEndpointResponse(ep))
	}

	var nextStr *string
	if nextCursor != nil {
		s := nextCursor.String()
		nextStr = &s
	}

	writeJSON(w, http.StatusOK, listEndpointsResponse{
		Items:      items,
		NextCursor: nextStr,
	})
}

func (h *endpointsHandler) update(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}
	id := domain.EndpointID(strings.TrimSpace(r.PathValue("id")))

	var req updateEndpointRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, h.log, err)
		return
	}

	updated, err := h.cp.UpdateEndpoint(r.Context(), controlplane.UpdateEndpointInput{
		TenantID:       tenant.ID,
		ID:             id,
		URL:            req.URL,
		Description:    req.Description,
		EventTypes:     req.EventTypes,
		RateLimitRPS:   req.RateLimitRPS,
		RateLimitBurst: req.RateLimitBurst,
		MaxConcurrency: req.MaxConcurrency,
		TimeoutMS:      req.TimeoutMS,
		MaxAttempts:    req.MaxAttempts,
		Enabled:        req.Enabled,
	})
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	writeJSON(w, http.StatusOK, toEndpointResponse(updated))
}

func (h *endpointsHandler) delete(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}
	id := domain.EndpointID(strings.TrimSpace(r.PathValue("id")))
	if err := h.cp.DeleteEndpoint(r.Context(), tenant.ID, id); err != nil {
		writeError(w, r, h.log, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *endpointsHandler) rotateSecret(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}
	id := domain.EndpointID(strings.TrimSpace(r.PathValue("id")))

	var req rotateSecretRequest
	if err := decodeJSON(r, &req); err != nil {
		// Allow empty body to use default 24h grace period.
		if !errors.Is(err, io.EOF) {
			writeError(w, r, h.log, err)
			return
		}
	}

	grace := time.Duration(req.GracePeriodSeconds) * time.Second
	rotated, err := h.cp.RotateEndpointSecret(r.Context(), tenant.ID, id, grace)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	writeJSON(w, http.StatusOK, rotateSecretResponse{
		EndpointID:              rotated.Endpoint.ID.String(),
		SigningSecret:           rotated.NewSigningSecret,
		PreviousSecretExpiresAt: rotated.PreviousSecretExpiresAt,
	})
}

func parseLimitParam(raw string) (int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, nil
	}
	val, err := strconv.Atoi(trimmed)
	if err != nil || val <= 0 {
		return 0, domain.InvalidInput("limit query parameter must be a positive integer", err)
	}
	return val, nil
}
