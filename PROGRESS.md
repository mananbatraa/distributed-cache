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

## Run 3 (Dec 17, 11:50 PM IST): final polish

Done:
- `internal/clock`: cached millisecond clock refreshed every 1 ms (atomic load, ~1 ns vs ~60 ns for
  time.Now on this VM); the node's store uses it. The server reads the real clock once per command
  (latency measured from the previous command's end within a pipelined batch) and collects key arguments
  into a per-connection buffer. Interleaved A/B: ~11% less time per command in BenchmarkPipelinedSetGet.
- SDK: retry loop instead of one redirect: follows chained MOVED, retries I/O / CLUSTERDOWN / READONLY with
  10 ms doubling backoff (cap 200 ms), `Options.MaxRetries` (default 4, negative disables), `Stats.Retries`.
  Before: 7 errors in 11M requests across a primary kill; after: 0 errors (12M and 10.7M request runs).
- `internal/loadgen` + `cmd/dcache-bench`: SDK-based load generator (workers, read ratio, uniform/Zipf keys,
  TTL, prefill, request or time bound), log-linear latency histogram (1.6% precision), text or JSON output.
  Built into the Docker image; `docker compose run --rm bench ...` (tools profile).
- Grafana 12 in the compose monitoring profile with a provisioned 20-panel dashboard
  (deploy/grafana); screenshot of a live failover under load in docs/grafana-dashboard.png and the README.
- README: SDK benchmark table (1 node / 3 local nodes / compose 3+3 on one 4-CPU VM, explained as a
  cost-of-distribution measurement), design notes on the cached clock and SDK retries, Grafana section.

Test status: 120 top-level Go tests + 3 fuzz targets passing with -race (`go test -race ./...`),
golangci-lint v2.16 clean, Go benchmarks smoke-run OK. Compose cluster verified by hand with the new image
(bench + Grafana + two primary kills under load).

## Improvement run (Dec 21, 1:20 PM Phoenix): failover without a full resync

Done:
- replid2: replicas adopt the primary's replication ID and keep a backlog of the stream they apply; a promoted
  replica keeps the old ID as a second one, valid up to its switch offset, so its siblings partial-resync.
  INFO shows master_replid, master_replid2 and second_repl_offset on both roles.
- Successor choice: replicas gossip (replid, offset), exchange digests directly before promoting, and the
  furthest one in the lost primary's history wins (was: lowest ID). `Membership.Successor`.
- Graceful leave stops the primary's heartbeats first (`Manager.Quiesce`), so offsets stand still.
- Fixed: a replica over the output limit was only dropped at the 10 s write deadline if the sender was already
  blocked writing to it (and never, during a full sync). It is now disconnected at once.
- BenchmarkResyncAfterFailover (200k keys): 273 ms / 27.4 MB -> 2.4 ms / 134 KB per replica.

Test status: 130 top-level Go tests + 3 fuzz targets passing with -race, golangci-lint v2.16 clean.

## Data loss around failovers, found by simulation (Dec 25)

[deterministic-sim-tester](https://github.com/mananbatraa/deterministic-sim-tester) runs five nodes of this code and
SDK clients under generated crashes, pauses and network faults (its `targets/dcache`).

Fixed:
- A primary that restarted before it was declared dead came back empty in the same epoch, and its replicas replaced
  everything they had by that. Replicas now keep their data (`replication.Term`), the primary steps down
  (`View.Superseded`) and `Successor` looks at where the data is from.
- A migration that was still running when its primary was deposed deleted keys from the copy the node had just synced.
- While a shard waited for its failover, other shards accepted writes for its keys, which the later NX restore dropped in
  favour of the old value. The shard now stays on the ring and answers CLUSTERDOWN.
- A replica that had just started, with nothing, could be chosen as the successor by its ID; it never promotes itself.
- A restarted primary accepted writes before it knew that it has to step down. It now joins first (`Cluster.joined`).
- With a partition between a restarted, empty primary and its replica, both took over in the same epoch, and the lower ID
  won. The one with a complete copy now takes a higher epoch (`Cluster.nextEpoch`).
- View changes are applied one at a time.

Mixed versions: nodes without these changes ignore the new gossip fields. A cluster of both was not tested.

Test status: 141 top-level Go tests + 3 fuzz targets passing with -race, golangci-lint clean.

## Data loss in planned restarts, found by simulation (Dec 26)

The simulator now also shuts nodes down with SIGTERM, one after the other.

Fixed:
- A primary said goodbye without waiting for its replicas, so the last writes were lost, or everything if its only
  replica had just been restarted itself. `Cluster.handOver` waits for a replica with all of the data.
- A replica that left while its primary was away took the only copy along (`Cluster.holdsLastCopy`).
- A primary without a replica gave up after the first failed attempt to move its keys (`Cluster.evacuate`).
- Two nodes with different views of the ring could send each other the same key, and both deleted it. Only the
  owner accepts a key now (`Cluster.cmdRestore`).
- The rebalancer of a primary that had just handed over could move keys to its successor and delete them, and the successor,
  still following, deleted them as well (`evacuating` in `Cluster.rebalance`).
- A replica could copy half of the keyspace from a primary that was moving its keys away (`Manager.Refuse`).
- A replica that had lost its link a few times waited up to 5 s before each later attempt, also after it had been in
  sync in between.
- A shutdown in the middle of a failover took a stale view for its role (`Cluster.failoverMu`).
- A connection that was accepted while the server closed kept `Close` waiting until its time was up.

Known limits: if a whole shard is stopped at the same time, its data is gone. There is no consensus about the layout, so nodes that
leave before the others have heard that the last one is back can still lose keys.

Test status: 150 top-level Go tests + 3 fuzz targets passing with -race, golangci-lint clean.

## Synchronous writes with WAIT (Dec 30)

Done:
- `WAIT numreplicas timeout` (`internal/replication/wait.go`): waits for replica ACKs up to the offset of the last write.
  It sends a PING when needed, and replicas now acknowledge every PING, and the end of a sync, at once. Old replicas
  still work and answer with their next periodic ACK.
- `-UNBLOCKED` if the node was demoted since the connection's first unconfirmed write (`Conn.LostWrites`, `Server.term`).
- `Conn.Block` for handlers that block: flushes earlier replies, notices a client disconnect and a server close.
- SDK `SetSync`, with `ErrNotReplicated` when too few replicas confirmed in time.
- `BenchmarkWait`: SET + WAIT 1 takes 86 us on loopback.

Known limit: after a MOVED for the write, a WAIT in the same pipeline still blocks on the wrong node, up to its timeout.

Test status: 161 top-level Go tests + 3 fuzz targets passing with -race, golangci-lint clean.

## Next steps

1. Let a demoted primary continue too, when it wrote nothing past the switch offset (Redis does). Needs proof
   that no write was in flight at demotion; see the comment in `Manager.setRole`.
2. Failover detection time dominates the dip in the dashboard (fail timeout 3s): consider a faster
   suspicion path (a primary's replica losing its link + peers agreeing) to cut it.
3. Tail latency under pipelining is still a few x Redis: try GOGC / GOMEMLIMIT tuning and sampling the
   per-command histogram.
4. Optional: hash type (HSET/HGET); `min-replicas-to-write`.
