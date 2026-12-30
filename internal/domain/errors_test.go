package domain_test

import (
	"errors"
	"strings"
	"testing"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

func TestDomainErrorWrappingAndMatching(t *testing.T) {
	t.Parallel()

	rootCause := errors.New("connection refused")
	err := domain.Unavailable("downstream unreachable", rootCause)

	if !errors.Is(err, rootCause) {
		t.Fatalf("expected errors.Is to match wrapped cause")
	}
	if !errors.Is(err, &domain.Error{Code: domain.CodeUnavailable}) {
		t.Fatalf("expected errors.Is to match by ErrorCode")
	}
	if errors.Is(err, &domain.Error{Code: domain.CodeNotFound}) {
		t.Fatalf("did not expect errors.Is to match different ErrorCode")
	}

	var domErr *domain.Error
	if !errors.As(err, &domErr) {
		t.Fatalf("expected errors.As to extract *domain.Error")
	}
	if domErr.Code != domain.CodeUnavailable {
		t.Fatalf("expected code %s, got %s", domain.CodeUnavailable, domErr.Code)
	}
	if domain.CodeOf(err) != domain.CodeUnavailable {
		t.Fatalf("expected CodeOf=%s, got %s", domain.CodeUnavailable, domain.CodeOf(err))
	}
	if domain.CodeOf(rootCause) != domain.CodeInternal {
		t.Fatalf("expected unknown error CodeOf=%s, got %s", domain.CodeInternal, domain.CodeOf(rootCause))
	}
	if !strings.Contains(err.Error(), "downstream unreachable") {
		t.Fatalf("unexpected Error() string: %s", err.Error())
	}
}
