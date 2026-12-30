package httpapi

import (
	"log/slog"
	"net/http"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/controlplane"
	"github.com/farhanalimohammadi/GO-WebHook/internal/app/ingest"
	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/config"
	"github.com/farhanalimohammadi/GO-WebHook/internal/ports"
)

// RouterConfig provides dependencies for constructing the API HTTP handler.
type RouterConfig struct {
	Ingest       *ingest.Service
	ControlPlane *controlplane.Service
	IDGen        ports.IDGenerator
	Logger       *slog.Logger
	AdminAPIKey  config.Secret
	MaxBodyBytes int64
}

// NewRouter constructs the stdlib net/http (Go 1.22+) API router with full middleware stack.
func NewRouter(cfg RouterConfig) http.Handler {
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	adminH := &adminHandler{cp: cfg.ControlPlane, log: log}
	eventsH := &eventsHandler{ingest: cfg.Ingest, log: log}
	endpointsH := &endpointsHandler{cp: cfg.ControlPlane, log: log}
	dlqH := &dlqHandler{cp: cfg.ControlPlane, log: log}

	adminAuth := adminAuthMiddleware(cfg.AdminAPIKey, log)
	tenantAuth := tenantAuthMiddleware(cfg.ControlPlane, log)

	mux := http.NewServeMux()

	// Admin bootstrap routes
	mux.Handle("POST /v1/admin/tenants", adminAuth(http.HandlerFunc(adminH.createTenant)))

	// Ingestion route
	mux.Handle("POST /v1/events", tenantAuth(http.HandlerFunc(eventsH.createEvent)))

	// Endpoint control plane routes
	mux.Handle("POST /v1/endpoints", tenantAuth(http.HandlerFunc(endpointsH.create)))
	mux.Handle("GET /v1/endpoints", tenantAuth(http.HandlerFunc(endpointsH.list)))
	mux.Handle("GET /v1/endpoints/{id}", tenantAuth(http.HandlerFunc(endpointsH.getByID)))
	mux.Handle("PATCH /v1/endpoints/{id}", tenantAuth(http.HandlerFunc(endpointsH.update)))
	mux.Handle("DELETE /v1/endpoints/{id}", tenantAuth(http.HandlerFunc(endpointsH.delete)))
	mux.Handle("POST /v1/endpoints/{id}/rotate-secret", tenantAuth(http.HandlerFunc(endpointsH.rotateSecret)))

	// Delivery inspection & DLQ replay routes
	mux.Handle("GET /v1/deliveries/{id}", tenantAuth(http.HandlerFunc(dlqH.getDelivery)))
	mux.Handle("GET /v1/dlq", tenantAuth(http.HandlerFunc(dlqH.listDLQ)))
	mux.Handle("POST /v1/dlq/{id}/replay", tenantAuth(http.HandlerFunc(dlqH.replayOne)))
	mux.Handle("POST /v1/dlq/replay-batch", tenantAuth(http.HandlerFunc(dlqH.replayBatch)))

	// Wrap global middlewares (outermost runs first):
	// Recover -> RequestID -> AccessLog -> MaxBody -> Mux
	var h http.Handler = mux
	h = maxBodyMiddleware(cfg.MaxBodyBytes)(h)
	h = accessLogMiddleware(log)(h)
	h = requestIDMiddleware(cfg.IDGen)(h)
	h = recoverMiddleware(log)(h)
	return h
}
