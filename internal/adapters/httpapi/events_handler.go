package httpapi

import (
	"encoding/json"
	"log/slog"
	"net/http"
	"strings"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/ingest"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/logger"
)

type eventsHandler struct {
	ingest *ingest.Service
	log    *slog.Logger
}

type ingestEventRequest struct {
	EventType  string          `json:"event_type"`
	EndpointID *string         `json:"endpoint_id,omitempty"`
	Payload    json.RawMessage `json:"payload"`
}

type ingestEventResponse struct {
	EventID          string `json:"event_id"`
	DeliveriesQueued int    `json:"deliveries_queued"`
	IdempotentReplay bool   `json:"idempotent_replay"`
}

func (h *eventsHandler) createEvent(w http.ResponseWriter, r *http.Request) {
	tenant, ok := tenantFromContext(r.Context())
	if !ok {
		writeError(w, r, h.log, domain.Unauthorized("unauthenticated request", nil))
		return
	}

	idemKey := r.Header.Get("Idempotency-Key")
	traceParent := strings.TrimSpace(r.Header.Get("traceparent"))

	var req ingestEventRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, h.log, err)
		return
	}

	var targetEP *domain.EndpointID
	if req.EndpointID != nil {
		epID := domain.EndpointID(strings.TrimSpace(*req.EndpointID))
		targetEP = &epID
	}

	out, err := h.ingest.Ingest(r.Context(), ingest.Input{
		TenantID:         tenant.ID,
		IdempotencyKey:   idemKey,
		EventType:        req.EventType,
		Payload:          req.Payload,
		TargetEndpointID: targetEP,
		TraceContext:     traceParent,
	})
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	ctx := logger.WithEventID(r.Context(), out.EventID.String())
	h.log.DebugContext(ctx, "event ingested",
		slog.Int("deliveries_queued", out.DeliveriesQueued),
		slog.Bool("idempotent_replay", out.IdempotentReplay),
	)

	writeJSON(w, http.StatusAccepted, ingestEventResponse{
		EventID:          out.EventID.String(),
		DeliveriesQueued: out.DeliveriesQueued,
		IdempotentReplay: out.IdempotentReplay,
	})
}
