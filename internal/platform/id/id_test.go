package id_test

import (
	"testing"

	"github.com/google/uuid"

	"github.com/farhanalimohammadi/GO-WebHook/internal/platform/id"
)

func TestUUIDv7UniquenessAndMonotonicity(t *testing.T) {
	t.Parallel()

	gen := id.NewUUIDv7()
	seen := make(map[string]struct{}, 1000)
	var prev string

	for i := range 1000 {
		cur, err := gen.New()
		if err != nil {
			t.Fatalf("iteration %d: New() failed: %v", i, err)
		}
		if _, dup := seen[cur]; dup {
			t.Fatalf("duplicate UUIDv7 generated: %s", cur)
		}
		seen[cur] = struct{}{}

		if prev != "" && cur < prev {
			t.Fatalf("UUIDv7 monotonicity violated: %s < %s", cur, prev)
		}
		prev = cur
	}
}

func TestStaticGenerator(t *testing.T) {
	t.Parallel()

	u1 := uuid.MustParse("01941234-5678-7000-8000-000000000001")
	u2 := uuid.MustParse("01941234-5678-7000-8000-000000000002")
	gen := id.NewStatic(u1, u2)

	got1, err := gen.NewUUID()
	if err != nil || got1 != u1 {
		t.Fatalf("want %s, got %s (err=%v)", u1, got1, err)
	}
	got2, err := gen.NewUUID()
	if err != nil || got2 != u2 {
		t.Fatalf("want %s, got %s (err=%v)", u2, got2, err)
	}
}
