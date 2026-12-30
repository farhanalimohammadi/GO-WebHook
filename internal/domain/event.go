package domain

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"strings"
	"time"
)

const MaxIdempotencyKeyLen = 255

// Event is an immutable webhook event recorded at ingestion time.
type Event struct {
	ID             EventID
	TenantID       TenantID
	IdempotencyKey string
	PayloadHash    []byte
	EventType      string
	Payload        []byte
	CreatedAt      time.Time
}

// ValidateIdempotencyKey ensures the Idempotency-Key header is non-empty, bounded, and printable ASCII.
func ValidateIdempotencyKey(key string) error {
	if key == "" || len(key) > MaxIdempotencyKeyLen {
		return InvalidInput("Idempotency-Key header must be between 1 and 255 characters", nil)
	}
	if strings.TrimSpace(key) != key {
		return InvalidInput("Idempotency-Key header must not have leading or trailing whitespace", nil)
	}
	for i := range len(key) {
		b := key[i]
		if b < 0x21 || b > 0x7e {
			return InvalidInput("Idempotency-Key header must contain only printable non-whitespace ASCII characters", nil)
		}
	}
	return nil
}

// CanonicalizeAndHashPayload validates JSON syntax, strips insignificant whitespace via json.Compact
// (preserving key order and exact numeric formatting), and computes its SHA-256 digest.
func CanonicalizeAndHashPayload(raw []byte) (compact []byte, hash []byte, err error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, nil, InvalidInput("event payload must not be empty", nil)
	}
	if !json.Valid(trimmed) {
		return nil, nil, InvalidInput("event payload must be valid JSON", nil)
	}
	// Require a JSON object as the webhook payload root.
	if trimmed[0] != '{' {
		return nil, nil, InvalidInput("event payload must be a JSON object", nil)
	}

	var buf bytes.Buffer
	buf.Grow(len(trimmed))
	if err = json.Compact(&buf, trimmed); err != nil {
		return nil, nil, InvalidInput("failed to canonicalize JSON payload", err)
	}

	compact = buf.Bytes()
	sum := sha256.Sum256(compact)
	return compact, sum[:], nil
}
