package domain_test

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

func TestValidateEndpointURL(t *testing.T) {
	t.Parallel()

	validProd := []string{
		"https://hooks.example.com/webhook",
		"https://api.customer.io:8443/v1/events?source=prod",
	}
	for _, u := range validProd {
		if err := domain.ValidateEndpointURL(u, false); err != nil {
			t.Errorf("expected valid prod URL %q, got error: %v", u, err)
		}
	}

	blockedProd := []struct {
		name string
		url  string
		code domain.ErrorCode
	}{
		{"empty", "", domain.CodeInvalidInput},
		{"http in prod", "http://hooks.example.com/hook", domain.CodeInvalidInput},
		{"ftp scheme", "ftp://hooks.example.com/hook", domain.CodeInvalidInput},
		{"userinfo", "https://user:pass@hooks.example.com/hook", domain.CodeInvalidInput},
		{"fragment", "https://hooks.example.com/hook#frag", domain.CodeInvalidInput},
		{"localhost", "https://localhost/hook", domain.CodeSecurityBlocked},
		{"sub localhost", "https://app.localhost/hook", domain.CodeSecurityBlocked},
		{"loopback v4", "https://127.0.0.1/hook", domain.CodeSecurityBlocked},
		{"zero v4", "https://0.0.0.0/hook", domain.CodeSecurityBlocked},
		{"rfc1918 10", "https://10.0.0.5/hook", domain.CodeSecurityBlocked},
		{"rfc1918 172", "https://172.16.0.1/hook", domain.CodeSecurityBlocked},
		{"rfc1918 192", "https://192.168.1.10/hook", domain.CodeSecurityBlocked},
		{"metadata imds", "https://169.254.169.254/latest/meta-data/", domain.CodeSecurityBlocked},
		{"cgnat", "https://100.64.0.1/hook", domain.CodeSecurityBlocked},
		{"ipv6 loopback", "https://[::1]/hook", domain.CodeSecurityBlocked},
		{"ipv6 ula", "https://[fc00::1]/hook", domain.CodeSecurityBlocked},
		{"ipv6 link local", "https://[fe80::1]/hook", domain.CodeSecurityBlocked},
		{"ipv4 mapped ipv6 loopback", "https://[::ffff:127.0.0.1]/hook", domain.CodeSecurityBlocked},
		{"ipv4 mapped ipv6 imds", "https://[::ffff:169.254.169.254]/hook", domain.CodeSecurityBlocked},
	}
	for _, tc := range blockedProd {
		err := domain.ValidateEndpointURL(tc.url, false)
		if err == nil {
			t.Errorf("[%s] expected error for %q, got nil", tc.name, tc.url)
			continue
		}
		if domain.CodeOf(err) != tc.code {
			t.Errorf("[%s] expected code %s, got %s (%v)", tc.name, tc.code, domain.CodeOf(err), err)
		}
	}

	// Dev override permits local HTTP for Chaos/dev testing.
	if err := domain.ValidateEndpointURL("http://127.0.0.1:8888/hook", true); err != nil {
		t.Fatalf("expected dev allowInsecureHTTP=true to allow local http, got %v", err)
	}
}

func TestEventTypePatternsAndValidation(t *testing.T) {
	t.Parallel()

	got := domain.EventTypePatterns("invoice.payment.succeeded")
	want := []string{"*", "invoice.*", "invoice.payment.*", "invoice.payment.succeeded"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("EventTypePatterns mismatch: want %v, got %v", want, got)
	}

	single := domain.EventTypePatterns("ping")
	wantSingle := []string{"*", "ping"}
	if !reflect.DeepEqual(single, wantSingle) {
		t.Fatalf("single segment mismatch: want %v, got %v", wantSingle, single)
	}

	patterns, err := domain.ValidateSubscriptionPatterns([]string{"invoice.*", "invoice.*", "user.created"})
	if err != nil {
		t.Fatalf("ValidateSubscriptionPatterns unexpected error: %v", err)
	}
	if !reflect.DeepEqual(patterns, []string{"invoice.*", "user.created"}) {
		t.Fatalf("expected deduplicated patterns, got %v", patterns)
	}

	if _, err = domain.ValidateSubscriptionPatterns([]string{"invoice.*.paid"}); err == nil {
		t.Fatal("expected mid-wildcard subscription pattern to fail")
	}
}

func TestCanonicalizeAndHashPayload(t *testing.T) {
	t.Parallel()

	p1 := []byte("{\n  \"amount\": 1000,\n  \"currency\": \"USD\"\n}")
	p2 := []byte(`{"amount":1000,"currency":"USD"}`)
	p3 := []byte(`{"amount":2000,"currency":"USD"}`)

	c1, h1, err := domain.CanonicalizeAndHashPayload(p1)
	if err != nil {
		t.Fatalf("p1 failed: %v", err)
	}
	c2, h2, err := domain.CanonicalizeAndHashPayload(p2)
	if err != nil {
		t.Fatalf("p2 failed: %v", err)
	}
	_, h3, err := domain.CanonicalizeAndHashPayload(p3)
	if err != nil {
		t.Fatalf("p3 failed: %v", err)
	}

	if !bytes.Equal(c1, c2) || !bytes.Equal(h1, h2) {
		t.Fatalf("expected whitespace-only difference to produce identical compact JSON & hash")
	}
	if bytes.Equal(h1, h3) {
		t.Fatalf("expected different payloads to produce different hashes")
	}

	for _, bad := range [][]byte{
		{},
		[]byte("not-json"),
		[]byte(`[1,2,3]`),
		[]byte(`"just a string"`),
	} {
		if _, _, badErr := domain.CanonicalizeAndHashPayload(bad); badErr == nil {
			t.Errorf("expected invalid payload %q to fail", string(bad))
		}
	}
}

func TestValidateIdempotencyKey(t *testing.T) {
	t.Parallel()

	if err := domain.ValidateIdempotencyKey("evt_2026_abc-123"); err != nil {
		t.Fatalf("valid key failed: %v", err)
	}
	for _, bad := range []string{"", " leadingspace", "with space", "line\nbreak", strings.Repeat("a", 256)} {
		if err := domain.ValidateIdempotencyKey(bad); err == nil {
			t.Errorf("expected invalid idempotency key %q to fail", bad)
		}
	}
}
