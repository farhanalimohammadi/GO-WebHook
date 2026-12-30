package httpapi

import (
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/controlplane"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

type dlqHandler struct {
	cp  *controlplane.Service
	log *slog.Logger
}

type deliveryResponse struct {
	ID             string     `json:"id"`
	EventID        string     `json:"event_id"`
	EndpointID     string     `json:"endpoint_id"`
	Status         string     `json:"status"`
	AttemptCount   int        `json:"attempt_count"`
	DeferralCount  int        `json:"deferral_count"`
	ScheduledAt    time.Time  `json:"scheduled_at"`
	ExpiresAt      time.Time  `json:"expires_at"`
	LastStatusCode *int       `json:"last_status_code,omitempty"`
	LastError      *string    `json:"last_error,omitempty"`
	CreatedAt      time.Time  `json:"created_at"`
	UpdatedAt      time.Time  `json:"updated_at"`
	CompletedAt    *time.Time `json:"completed_at,omitempty"`
}

type attemptResponse struct {
	ID              string    `json:"id"`
	AttemptNumber   int       `json:"attempt_number"`
	HTTPStatusCode  *int      `json:"http_status_code,omitempty"`
	LatencyMS       int       `json:"latency_ms"`
	ResponseSnippet *string   `json:"response_snippet,omitempty"`
	ErrorMessage    *string   `json:"error_message,omitempty"`
	CreatedAt       time.Time `json:"created_at"`
}

type deliveryDetailsResponse struct {
	Delivery deliveryResponse  `json:"delivery"`
	Attempts []attemptResponse `json:"attempts"`
}

type listDLQResponse struct {
	Items      []deliveryResponse `json:"items"`
	NextCursor *string            `json:"next_cursor,omitempty"`
}

type replayResponse struct {
	DeliveryID string `json:"delivery_id"`
	EndpointID string `json:"endpoint_id"`
	EventID    string `json:"event_id"`
	Status     string `json:"status"`
}

type replayBatchRequest struct {
	EndpointID *string `json:"endpoint_id"`
	Limit      int     `json:"limit"`
}

type replayBatchResponse struct {
	ReplayedCount int      `json:"replayed_count"`
	DeliveryIDs   []string `json:"delivery_ids"`
}

func toDeliveryResponse(d domain.Delivery) deliveryResponse {
	return deliveryResponse{
		ID:             d.ID.String(),
		EventID:        d.EventID.String(),
		EndpointID:     d.EndpointID.String(),
		Status:         string(d.Status),
		AttemptCount:   d.AttemptCount,
		DeferralCount:  d.DeferralCount,
		ScheduledAt:    d.ScheduledAt,
		ExpiresAt:      d.ExpiresAt,
		LastStatusCode: d.LastStatusCode,
		LastError:      d.LastError,
		CreatedAt:      d.CreatedAt,
		UpdatedAt:      d.UpdatedAt,
		CompletedAt:    d.CompletedAt,
	}
}

func (h *dlqHandler) getDelivery(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}
	id := domain.DeliveryID(strings.TrimSpace(r.PathValue("id")))

	details, err := h.cp.GetDeliveryWithAttempts(r.Context(), tenant.ID, id)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	attempts := make([]attemptResponse, 0, len(details.Attempts))
	for _, a := range details.Attempts {
		attempts = append(attempts, attemptResponse{
			ID:              a.ID.String(),
			AttemptNumber:   a.AttemptNumber,
			HTTPStatusCode:  a.HTTPStatusCode,
			LatencyMS:       a.LatencyMS,
			ResponseSnippet: a.ResponseSnippet,
			ErrorMessage:    a.ErrorMessage,
			CreatedAt:       a.CreatedAt,
		})
	}

	writeJSON(w, http.StatusOK, deliveryDetailsResponse{
		Delivery: toDeliveryResponse(details.Delivery),
		Attempts: attempts,
	})
}

func (h *dlqHandler) listDLQ(w http.ResponseWriter, r *http.Request) {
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

	var epFilter *domain.EndpointID
	if rawEP := strings.TrimSpace(r.URL.Query().Get("endpoint_id")); rawEP != "" {
		e := domain.EndpointID(rawEP)
		epFilter = &e
	}

	var cursor *domain.DeliveryID
	if rawCursor := strings.TrimSpace(r.URL.Query().Get("cursor")); rawCursor != "" {
		c := domain.DeliveryID(rawCursor)
		cursor = &c
	}

	rows, nextCursor, err := h.cp.ListDLQ(r.Context(), tenant.ID, epFilter, cursor, limit)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	items := make([]deliveryResponse, 0, len(rows))
	for _, d := range rows {
		items = append(items, toDeliveryResponse(d))
	}

	var nextStr *string
	if nextCursor != nil {
		s := nextCursor.String()
		nextStr = &s
	}

	writeJSON(w, http.StatusOK, listDLQResponse{
		Items:      items,
		NextCursor: nextStr,
	})
}

func (h *dlqHandler) replayOne(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}
	id := domain.DeliveryID(strings.TrimSpace(r.PathValue("id")))

	replayed, err := h.cp.ReplayDLQDelivery(r.Context(), tenant.ID, id)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	writeJSON(w, http.StatusOK, replayResponse{
		DeliveryID: replayed.DeliveryID.String(),
		EndpointID: replayed.EndpointID.String(),
		EventID:    replayed.EventID.String(),
		Status:     string(domain.DeliveryStatusPending),
	})
}

func (h *dlqHandler) replayBatch(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}

	var req replayBatchRequest
	if err := decodeJSON(r, &req); err != nil {
		if !errors.Is(err, io.EOF) {
			writeError(w, r, h.log, err)
			return
		}
	}

	var epFilter *domain.EndpointID
	if req.EndpointID != nil && strings.TrimSpace(*req.EndpointID) != "" {
		e := domain.EndpointID(strings.TrimSpace(*req.EndpointID))
		epFilter = &e
	}

	replayed, err := h.cp.ReplayDLQBatch(r.Context(), tenant.ID, epFilter, req.Limit)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	ids := make([]string, 0, len(replayed))
	for _, rpl := range replayed {
		ids = append(ids, rpl.DeliveryID.String())
	}

	writeJSON(w, http.StatusOK, replayBatchResponse{
		ReplayedCount: len(ids),
		DeliveryIDs:   ids,
	})
}
