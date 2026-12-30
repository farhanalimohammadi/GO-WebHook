package domain

import "strings"

// Typed identifiers prevent accidental argument transposition across domain boundaries
// while keeping internal/domain 100% free of external UUID dependencies.
type (
	TenantID   string
	EndpointID string
	EventID    string
	DeliveryID string
	AttemptID  string
)

func (id TenantID) String() string   { return string(id) }
func (id EndpointID) String() string { return string(id) }
func (id EventID) String() string    { return string(id) }
func (id DeliveryID) String() string { return string(id) }
func (id AttemptID) String() string  { return string(id) }

func (id TenantID) IsEmpty() bool   { return strings.TrimSpace(string(id)) == "" }
func (id EndpointID) IsEmpty() bool { return strings.TrimSpace(string(id)) == "" }
func (id EventID) IsEmpty() bool    { return strings.TrimSpace(string(id)) == "" }
func (id DeliveryID) IsEmpty() bool { return strings.TrimSpace(string(id)) == "" }
func (id AttemptID) IsEmpty() bool  { return strings.TrimSpace(string(id)) == "" }
