# Progress

Handoff notes between build runs (Dec 17 2026 schedule: 3 runs).

## Run 1 (Dec 17, 12:50 PM IST): first build

Done:
- RESP2 codec (arrays + inline with quotes, limits, fuzz test) and Redis glob matcher (linear-time, fuzzed).
- Store: 64 lock shards, per-shard LRU, global maxmemory with sampled cross-shard LRU or noeviction,
  lazy + active (Redis-style sampling) expiry, effect hook with per-shard sequence numbers.
- Ring: consistent hashing with 160 vnodes laid out over the 16384 Redis hash slots (O(1) slot table),
  hash tags, slot ranges for CLUSTER SLOTS/SHARDS/NODES.
- Server: pipelined RESP server, ~45 string/key/TTL/server commands, MOVED/CROSSSLOT routing,
  READONLY replica reads, INFO, CONFIG GET, HELLO (RESP2 only), CLIENT, COMMAND.
- Cluster: heartbeat gossip with incarnations, failure detection, shards with epoch-based primary election,
  replica promotion, demotion of a returning primary, NX key migration on ring change and graceful leave.
- Replication: PSYNC full sync spliced on the live stream without pausing writes, ACK lag,
  output-buffer limit, REPLICAOF / ROLE, replicas ignore maxmemory and mirror evictions.
- Prometheus metrics, env/flag config, `dcache` binary with `healthcheck`, Dockerfile (distroless),
  6-node docker-compose cluster (3 shards x primary+replica) + Prometheus, compose smoke script.
- Go SDK `pkg/client`: client-side ring routing via DCACHE.TOPOLOGY, parallel multi-key fan-out,
  MOVED/failure refresh + retry, replica reads.
- bench/run.sh: redis-benchmark vs real Redis, single node and 3-shard clusters; results in bench/results.md.
- CI: golangci-lint v2.16, race tests (with redis-cli installed), short fuzzing, Go benchmarks, compose smoke test.

Test status: 83 top-level Go tests passing with -race (`go test -race ./...`), golangci-lint clean,
compose smoke test passing locally (routing, replication, redis-benchmark --cluster, failover + rejoin).

Verified by hand: redis-cli -c, redis-benchmark --cluster, go-redis ClusterClient all work against the cluster.

## Next steps

1. Tail latency: dcache p99 is 3-5x Redis under pipelining (bench/results.md). Profile allocations on the
   request path (string(key) conversions, per-command arg slices, histogram observe) and GC; consider
   reusing arg buffers per connection and GOGC tuning.
2. Partial resync: keep a replication backlog so a briefly disconnected replica does not full-sync.
3. Unit tests for replication package edge cases (output-buffer overflow, malformed stream) and metrics.
4. Grafana dashboard for the compose monitoring profile; README screenshot.
5. Benchmark with the Go SDK / a Go load tool (multi-node scaling: 1 vs 3 vs 6 nodes) and add a table.
6. Optional: hash type (HSET/HGET) since redis-benchmark's default suite uses it; WAIT for sync replication.
