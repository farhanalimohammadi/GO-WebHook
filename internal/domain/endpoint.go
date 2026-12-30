package domain

import (
	"fmt"
	"net/netip"
	"net/url"
	"strings"
	"time"
)

const (
	MaxEndpointURLLen     = 2048
	MaxEndpointDescLen    = 512
	MaxEventTypesPerEP    = 64
	MaxEventTypeLen       = 128
	MinEndpointTimeoutMS  = 500
	MaxEndpointTimeoutMS  = 30000
	MinEndpointAttempts   = 1
	MaxEndpointAttempts   = 20
	DefaultRateLimitRPS   = 50
	DefaultRateLimitBurst = 100
	DefaultMaxConcurrency = 10
	DefaultTimeoutMS      = 10000
	DefaultMaxAttempts    = 8
	MinRotationGrace      = 60 * time.Second
	MaxRotationGrace      = 7 * 24 * time.Hour
	DefaultRotationGrace  = 24 * time.Hour
)

// Endpoint defines a customer webhook target and its resilience/security policies.
type Endpoint struct {
	ID                      EndpointID
	TenantID                TenantID
	URL                     string
	Description             string
	EventTypes              []string
	SigningSecretEnc        []byte
	PreviousSecretEnc       []byte
	PreviousSecretExpiresAt *time.Time
	RateLimitRPS            int
	RateLimitBurst          int
	MaxConcurrency          int
	TimeoutMS               int
	MaxAttempts             int
	Enabled                 bool
	CreatedAt               time.Time
	UpdatedAt               time.Time
}

// EndpointLimits encapsulates mutable per-endpoint resilience settings.
type EndpointLimits struct {
	RateLimitRPS   int
	RateLimitBurst int
	MaxConcurrency int
	TimeoutMS      int
	MaxAttempts    int
}

// ValidateLimits validates rate limit, concurrency, timeout, and retry bounds.
func (l EndpointLimits) Validate() error {
	if l.RateLimitRPS <= 0 || l.RateLimitRPS > 10000 {
		return InvalidInput("rate_limit_rps must be between 1 and 10000", nil)
	}
	if l.RateLimitBurst <= 0 || l.RateLimitBurst > 50000 {
		return InvalidInput("rate_limit_burst must be between 1 and 50000", nil)
	}
	if l.MaxConcurrency <= 0 || l.MaxConcurrency > 500 {
		return InvalidInput("max_concurrency must be between 1 and 500", nil)
	}
	if l.TimeoutMS < MinEndpointTimeoutMS || l.TimeoutMS > MaxEndpointTimeoutMS {
		return InvalidInput(fmt.Sprintf("timeout_ms must be between %d and %d", MinEndpointTimeoutMS, MaxEndpointTimeoutMS), nil)
	}
	if l.MaxAttempts < MinEndpointAttempts || l.MaxAttempts > MaxEndpointAttempts {
		return InvalidInput(fmt.Sprintf("max_attempts must be between %d and %d", MinEndpointAttempts, MaxEndpointAttempts), nil)
	}
	return nil
}

var blockedRegistrationPrefixes = []netip.Prefix{
	netip.MustParsePrefix("0.0.0.0/8"),
	netip.MustParsePrefix("100.64.0.0/10"),
	netip.MustParsePrefix("192.0.0.0/24"),
	netip.MustParsePrefix("198.18.0.0/15"),
	netip.MustParsePrefix("240.0.0.0/4"),
	netip.MustParsePrefix("255.255.255.255/32"),
	netip.MustParsePrefix("64:ff9b::/96"),
}

// ValidateEndpointURL enforces URL hygiene and blocks literal private/loopback IPs at registration.
// Note: Authoritative SSRF & DNS Rebinding protection is enforced at TCP connect time in sender.
func ValidateEndpointURL(rawURL string, allowInsecureHTTP bool) error {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return InvalidInput("endpoint url must not be empty", nil)
	}
	if len(trimmed) > MaxEndpointURLLen {
		return InvalidInput("endpoint url exceeds maximum length of 2048 characters", nil)
	}

	u, err := url.Parse(trimmed)
	if err != nil {
		return InvalidInput("endpoint url is malformed", err)
	}

	scheme := strings.ToLower(u.Scheme)
	switch scheme {
	case "https":
	case "http":
		if !allowInsecureHTTP {
			return InvalidInput("endpoint url must use https scheme", nil)
		}
	default:
		return InvalidInput("endpoint url scheme must be https", nil)
	}

	if u.Host == "" || u.Hostname() == "" {
		return InvalidInput("endpoint url must include a valid host", nil)
	}
	if u.User != nil {
		return InvalidInput("endpoint url must not contain embedded user credentials", nil)
	}
	if u.Fragment != "" {
		return InvalidInput("endpoint url must not contain a fragment", nil)
	}

	host := strings.ToLower(u.Hostname())
	if !allowInsecureHTTP {
		if host == "localhost" || strings.HasSuffix(host, ".localhost") || strings.HasSuffix(host, ".internal") {
			return SecurityBlocked("endpoint url host is not permitted", nil)
		}
		if ip, parseErr := netip.ParseAddr(host); parseErr == nil {
			if isDisallowedLiteralIP(ip) {
				return SecurityBlocked("endpoint url targets a private or reserved IP address", nil)
			}
		}
	}

	return nil
}

func isDisallowedLiteralIP(addr netip.Addr) bool {
	ip := addr.Unmap()
	if ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() {
		return true
	}
	for _, prefix := range blockedRegistrationPrefixes {
		if prefix.Contains(ip) {
			return true
		}
	}
	return false
}

// ValidateEventType validates an incoming event_type (e.g. "invoice.paid").
func ValidateEventType(eventType string) error {
	trimmed := strings.TrimSpace(eventType)
	if trimmed == "" || len(trimmed) > MaxEventTypeLen {
		return InvalidInput("event_type must be between 1 and 128 characters", nil)
	}
	if strings.Contains(trimmed, "*") {
		return InvalidInput("event_type must not contain wildcard '*'", nil)
	}
	if strings.HasPrefix(trimmed, ".") || strings.HasSuffix(trimmed, ".") || strings.Contains(trimmed, "..") {
		return InvalidInput("event_type has invalid dot placement", nil)
	}
	for _, ch := range trimmed {
		if !isEventTypeChar(ch) {
			return InvalidInput("event_type contains invalid characters (allowed: a-z, A-Z, 0-9, '.', '_', '-')", nil)
		}
	}
	return nil
}

// ValidateSubscriptionPatterns validates endpoint event_types filters (e.g. "*", "invoice.*", "invoice.paid").
func ValidateSubscriptionPatterns(patterns []string) ([]string, error) {
	if len(patterns) == 0 {
		return []string{"*"}, nil
	}
	if len(patterns) > MaxEventTypesPerEP {
		return nil, InvalidInput(fmt.Sprintf("event_types cannot exceed %d patterns", MaxEventTypesPerEP), nil)
	}

	seen := make(map[string]struct{}, len(patterns))
	cleaned := make([]string, 0, len(patterns))
	for _, raw := range patterns {
		p := strings.TrimSpace(raw)
		if p == "" || len(p) > MaxEventTypeLen {
			return nil, InvalidInput("subscription pattern must be between 1 and 128 characters", nil)
		}
		if p != "*" {
			check := p
			if strings.HasSuffix(p, ".*") {
				check = strings.TrimSuffix(p, ".*")
			}
			if err := ValidateEventType(check); err != nil {
				return nil, InvalidInput(fmt.Sprintf("invalid subscription pattern %q", p), err)
			}
		}
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			cleaned = append(cleaned, p)
		}
	}
	return cleaned, nil
}

// EventTypePatterns expands a concrete event_type into all hierarchical subscription patterns
// suitable for PostgreSQL GIN array overlap queries (`event_types && $2::TEXT[]`).
// Example: "invoice.payment.succeeded" -> ["*", "invoice.*", "invoice.payment.*", "invoice.payment.succeeded"].
func EventTypePatterns(eventType string) []string {
	parts := strings.Split(eventType, ".")
	patterns := make([]string, 0, len(parts)+1)
	patterns = append(patterns, "*")

	var b strings.Builder
	for i := range len(parts) - 1 {
		if i > 0 {
			b.WriteByte('.')
		}
		b.WriteString(parts[i])
		patterns = append(patterns, b.String()+".*")
	}

	patterns = append(patterns, eventType)
	return patterns
}

func isEventTypeChar(ch rune) bool {
	return (ch >= 'a' && ch <= 'z') ||
		(ch >= 'A' && ch <= 'Z') ||
		(ch >= '0' && ch <= '9') ||
		ch == '.' || ch == '_' || ch == '-'
}
