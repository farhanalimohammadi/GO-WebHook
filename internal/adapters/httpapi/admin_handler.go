package httpapi

import (
	"log/slog"
	"net/http"
	"time"

	"github.com/farhanalimohammadi/GO-WebHook/internal/app/controlplane"
)

type adminHandler struct {
	cp  *controlplane.Service
	log *slog.Logger
}

type createTenantRequest struct {
	Name string `json:"name"`
}

type createTenantResponse struct {
	ID           string    `json:"id"`
	Name         string    `json:"name"`
	APIKeyPrefix string    `json:"api_key_prefix"`
	APIKey       string    `json:"api_key"`
	CreatedAt    time.Time `json:"created_at"`
}

func (h *adminHandler) createTenant(w http.ResponseWriter, r *http.Request) {
	var req createTenantRequest
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, r, h.log, err)
		return
	}

	created, err := h.cp.CreateTenant(r.Context(), req.Name)
	if err != nil {
		writeError(w, r, h.log, err)
		return
	}

	writeJSON(w, http.StatusCreated, createTenantResponse{
		ID:           created.Tenant.ID.String(),
		Name:         created.Tenant.Name,
		APIKeyPrefix: created.Tenant.APIKeyPrefix,
		APIKey:       created.RawAPIKey,
		CreatedAt:    created.Tenant.CreatedAt,
	})
}
