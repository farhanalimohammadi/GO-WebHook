package redis_test

import (
	"fmt"
	"testing"

	redisadapter "github.com/farhanalimohammadi/GO-WebHook/internal/adapters/redis"
	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

func TestSharderDeterminismKeysAndDistribution(t *testing.T) {
	t.Parallel()

	s := redisadapter.NewSharder("webhooks:stream", 16)
	if s.ShardCount() != 16 {
		t.Fatalf("expected 16 shards, got %d", s.ShardCount())
	}

	if got := s.StreamKey(3); got != "webhooks:stream:{3}" {
		t.Fatalf("unexpected StreamKey: %s", got)
	}
	if got := s.RetryZSetKey(3); got != "webhooks:retry:{3}" {
		t.Fatalf("unexpected RetryZSetKey: %s", got)
	}
	if got := s.RetryMetaKey(3); got != "webhooks:retry_meta:{3}" {
		t.Fatalf("unexpected RetryMetaKey: %s", got)
	}

	ep := domain.EndpointID("01941234-5678-7000-8000-000000000042")
	first := s.ShardForEndpoint(ep)
	for range 100 {
		if got := s.ShardForEndpoint(ep); got != first {
			t.Fatalf("non-deterministic shard: got %d vs %d", got, first)
		}
	}

	// Verify reasonable spread across all 16 shards for 1,600 distinct IDs.
	counts := make([]int, 16)
	for i := range 1600 {
		id := domain.EndpointID(fmt.Sprintf("01941234-5678-7000-8000-%012d", i))
		sh := s.ShardForEndpoint(id)
		if sh < 0 || sh >= 16 {
			t.Fatalf("shard out of range: %d", sh)
		}
		counts[sh]++
	}
	for sh, c := range counts {
		if c < 40 {
			t.Fatalf("shard %d received unexpectedly few endpoints (%d out of 1600)", sh, c)
		}
	}
}
