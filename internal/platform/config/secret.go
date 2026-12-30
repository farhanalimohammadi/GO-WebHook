package config

import (
	"encoding/json"
	"log/slog"
)

const redactedValue = "[REDACTED]"

// Secret wraps sensitive string values (passwords, DSNs, API/signing keys) so they can never
// accidentally leak through fmt, slog, encoding/json, or text marshaling.
type Secret string

func (Secret) String() string {
	return redactedValue
}

func (Secret) GoString() string {
	return redactedValue
}

func (Secret) LogValue() slog.Value {
	return slog.StringValue(redactedValue)
}

func (Secret) MarshalText() ([]byte, error) {
	return []byte(redactedValue), nil
}

func (Secret) MarshalJSON() ([]byte, error) {
	return json.Marshal(redactedValue)
}

// UnmarshalText allows caarlos0/env and text decoders to populate Secret values cleanly.
func (s *Secret) UnmarshalText(text []byte) error {
	*s = Secret(text)
	return nil
}

// Value explicitly extracts the underlying raw secret value at the exact point of use.
func (s Secret) Value() string {
	return string(s)
}

// IsEmpty reports whether the underlying secret is empty.
func (s Secret) IsEmpty() bool {
	return len(s) == 0
}
