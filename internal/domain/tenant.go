package domain

import (
	"strings"
	"time"
)

const (
	MaxTenantNameLen = 128
	APIKeyPrefixTag  = "whk_live_"
)

// Tenant represents an isolated customer owning endpoints, events, and deliveries.
type Tenant struct {
	ID           TenantID
	Name         string
	APIKeyPrefix string
	APIKeyHash   []byte
	Enabled      bool
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// ValidateTenantName validates a tenant display name.
func ValidateTenantName(name string) error {
	trimmed := strings.TrimSpace(name)
	if trimmed == "" {
		return InvalidInput("tenant name must not be empty", nil)
	}
	if len(trimmed) > MaxTenantNameLen {
		return InvalidInput("tenant name exceeds maximum length of 128 characters", nil)
	}
	return nil
}
