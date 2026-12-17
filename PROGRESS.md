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

## Run 2 (Dec 17, 5:50 PM IST): partial resync and request-path allocations

Done:
- Replication backlog (ring buffer, `--repl-backlog-size`, default 1 MiB) and partial resync:
  `PSYNC <replid> <offset>` -> `+CONTINUE` when the offset is still in the ring. Every stream byte now
  has a global offset; full sync ends with `DCACHE.SYNCED <offset>` after the snapshot/stream splice, PINGs go
  through the backlog, ACKs and lag are in stream offsets, promotion rotates the replication ID.
- INFO replication: master_repl_offset, repl_backlog_*, sync_full / sync_partial_ok, dcache_partial_syncs;
  ROLE reports the master offset; new metrics (offset, partial/served sync counters).
- New `internal/replication` tests: backlog vs naive history (random sizes), full sync under concurrent
  writers with offsets matching byte for byte, partial resync through a TCP proxy that cuts the link,
  backlog overrun -> full sync, promotion starts a new history, raw PSYNC CONTINUE/FULLRESYNC, output-limit
  disconnect of a slow replica, chained PSYNC refused, malformed stream, encode round trip.
- `internal/metrics` tests (scrape + promlint), config test for the backlog flag.
- RESP decoder: no per-line allocation, command arrays decoded directly (ReadCommand 9 -> 4 allocs,
  459 -> 167 ns); `BenchmarkPipelinedSetGet` 136 -> 64 allocs per 16 commands, ~27% less time per command.
  Differential fuzz test (fast decoder vs ReadValue), added to CI.
- bench/results.md re-run (machine was noisier: Redis numbers dropped too); README updated.

Test status: 98 top-level Go tests + 2 fuzz targets passing with -race, golangci-lint v2.16 clean.

## Next steps

1. Tail latency: p99 under pipelining is still 2.5-4x Redis. CPU profile shows time.Now (latency histogram
   + store clock) at ~13% of the in-process benchmark: consider a cached millisecond clock for the store and
   sampling the per-command histogram. Then GOGC / GOMEMLIMIT tuning.
2. replid2: let replicas of a failed primary partial-resync from the promoted replica (needs the replica to
   keep its own backlog of the stream it applied).
3. Grafana dashboard for the compose monitoring profile; README screenshot.
4. Benchmark with the Go SDK / a Go load tool (multi-node scaling: 1 vs 3 vs 6 nodes) and add a table.
5. Optional: hash type (HSET/HGET) since redis-benchmark's default suite uses it; WAIT for sync replication.
