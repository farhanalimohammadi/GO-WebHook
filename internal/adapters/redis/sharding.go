package redis

import (
	"fmt"
	"hash/fnv"

	"github.com/farhanalimohammadi/GO-WebHook/internal/domain"
)

// Sharder maps endpoints deterministically to sharded Redis keys using Cluster-safe {shard} hash tags.
// Co-locating stream, retry ZSET, and retry metadata under the same {shard} hash tag ensures
// multi-key Lua scripts remain atomic even on Redis Cluster and isolates noisy neighbors across shards.
type Sharder struct {
	streamPrefix string
	retryPrefix  string
	shardCount   int
}

func NewSharder(streamPrefix string, shardCount int) Sharder {
	if streamPrefix == "" {
		streamPrefix = "webhooks:stream"
	}
	if shardCount <= 0 {
		shardCount = 16
	}
	return Sharder{
		streamPrefix: streamPrefix,
		retryPrefix:  "webhooks:retry",
		shardCount:   shardCount,
	}
}

func (s Sharder) ShardCount() int {
	return s.shardCount
}

// ShardForEndpoint computes a deterministic shard index in [0, ShardCount) using FNV-1a 32-bit hashing.
func (s Sharder) ShardForEndpoint(endpointID domain.EndpointID) int {
	h := fnv.New32a()
	_, _ = h.Write([]byte(endpointID.String()))
	return int(h.Sum32() % uint32(s.shardCount)) //nolint:gosec // shardCount is strictly bounded (1..256)
}

func (s Sharder) StreamKey(shard int) string {
	return fmt.Sprintf("%s:{%d}", s.streamPrefix, shard)
}

func (s Sharder) RetryZSetKey(shard int) string {
	return fmt.Sprintf("%s:{%d}", s.retryPrefix, shard)
}

func (s Sharder) RetryMetaKey(shard int) string {
	return fmt.Sprintf("%s_meta:{%d}", s.retryPrefix, shard)
}
