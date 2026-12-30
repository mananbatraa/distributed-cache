# dcache: a Redis-compatible distributed cache in Go

[![CI](https://github.com/mananbatraa/distributed-cache/actions/workflows/ci.yml/badge.svg)](https://github.com/mananbatraa/distributed-cache/actions/workflows/ci.yml)

dcache is an in-memory key-value cache that speaks the Redis protocol (RESP2),
so `redis-cli`, `redis-benchmark`, go-redis and other Redis clients work with it
unchanged, and that scales out over a cluster of nodes:

- **Redis wire compatibility**: strings, counters and TTLs (`GET SET SETNX SETEX
  GETSET GETDEL GETEX MGET MSET INCR DECR INCRBY APPEND STRLEN DEL EXISTS EXPIRE
  PEXPIRE EXPIREAT TTL PTTL EXPIRETIME PERSIST KEYS SCAN TYPE`, `SET` with
  `EX/PX/EXAT/PXAT/NX/XX/KEEPTTL/GET`), plus `PING INFO CONFIG GET HELLO CLIENT
  COMMAND DBSIZE FLUSHALL`, inline commands and pipelining.
- **Consistent hashing with virtual nodes**: 160 points per shard on a 64-bit
  ring. The ring is laid out over the 16384 Redis Cluster hash slots, so the
  cluster can describe itself with `CLUSTER SLOTS / SHARDS / NODES` and
  **standard Redis Cluster clients route keys natively** (go-redis
  `ClusterClient`, `redis-cli -c`, `redis-benchmark --cluster`).
- **Primary-replica replication**: full sync spliced onto a live change stream
  without pausing writes, replica lag tracking, read scaling with `READONLY`.
- **Synchronous writes on request**: `WAIT numreplicas timeout` returns once that
  many replicas have confirmed the client's writes; the SDK has `SetSync`.
- **Automatic failover**: gossip-based failure detection, promotion of the most
  up-to-date replica with epochs, the other replicas continue from it without a
  full sync, and a returning old primary demotes itself and resyncs.
- **Cluster membership and rebalancing**: heartbeat gossip; when nodes join or
  leave, keys move to their new owner, and a node that shuts down hands off its
  keys (or its shard, if it has a replica) first.
- **Memory limit with LRU eviction** (`allkeys-lru`, sampled across lock shards
  like Redis' `maxmemory-samples`) or `noeviction`.
- **TTL expiry, lazy and active**: expired keys vanish on access and a
  background sampler reclaims keys nobody reads again.
- **Go client SDK** (`pkg/client`) that builds the same ring locally and sends
  each request straight to the owning node, following chained `MOVED`
  redirects and retrying transient failures with backoff during failovers.
- **Prometheus metrics and a Grafana dashboard**, a 6-node docker-compose
  cluster, benchmarks against real Redis, and `dcache-bench`, a Go load
  generator (read/write mix, Zipf-skewed keys, latency percentiles).

![Grafana dashboard: a 6-node cluster under 50k ops/s while node3 is killed and replica3 takes over](docs/grafana-dashboard.png)

*The provisioned Grafana dashboard during a `dcache-bench` run (32 clients,
85% reads, Zipf keys, 30 s TTLs). At 18:48:20 `node3` is killed: traffic dips
while the failure detector waits out its timeout, `replica3` is promoted, and
the load generator finishes 10.7M requests with zero errors; `node3` then
rejoins as a replica.*

## Quick start

### A 6-node cluster with Docker Compose

Three shards, each with a primary and a replica:

```bash
docker compose up -d --build
docker compose run --rm cli redis-cli -c -h node1 set user:1 alice
docker compose run --rm cli redis-cli -c -h node3 get user:1        # follows MOVED
docker compose run --rm cli redis-cli -h node1 cluster nodes
docker compose run --rm cli redis-benchmark --cluster -h node1 -t set,get -q

docker compose kill node1          # crash a primary ...
docker compose run --rm cli redis-cli -h node2 cluster nodes        # ... replica1 is now master
docker compose start node1         # node1 comes back as a replica of replica1

docker compose --profile monitoring up -d   # Prometheus :9090, Grafana :3000 (dashboard "dcache cluster")
docker compose run --rm bench -duration 30s -clients 32 -read 0.9 -zipf 1.1
```

`scripts/compose-smoke.sh` runs all of this as an automated test (CI runs it).

### One node

```bash
go run ./cmd/dcache --addr :6379 --maxmemory 256mb
redis-cli set greeting hello EX 60
redis-cli ttl greeting
```

### From Go

Any Redis client works. With go-redis' cluster client:

```go
rdb := redis.NewClusterClient(&redis.ClusterOptions{Addrs: []string{"node1:6379"}})
rdb.Set(ctx, "user:42", "alice", time.Hour)
```

Or with the dcache SDK, which routes with the ring itself:

```go
c, err := client.New(ctx, client.Options{Seeds: []string{"node1:6379"}, ReadFromReplicas: true})
err = c.Set(ctx, "user:42", []byte("alice"), time.Hour)
err = c.SetSync(ctx, "order:7", []byte("paid"), 0, 1, time.Second) // on a replica too, or an error
vals, err := c.MGet(ctx, "user:1", "user:2", "user:3") // one pipeline per shard, in parallel
```

## Architecture

```mermaid
flowchart LR
    subgraph clients[Clients]
        cli[redis-cli -c]
        gr[go-redis ClusterClient]
        sdk[dcache Go SDK]
    end

    subgraph shardA[Shard A]
        pA[(node1 primary)]
        rA[(replica1)]
    end
    subgraph shardB[Shard B]
        pB[(node2 primary)]
        rB[(replica2)]
    end
    subgraph shardC[Shard C]
        pC[(node3 primary)]
        rC[(replica3)]
    end

    cli -- "RESP, MOVED redirects" --> pA
    gr -- "CLUSTER SLOTS, then direct" --> pB
    sdk -- "DCACHE.TOPOLOGY, local ring" --> pC
    pA -- "PSYNC stream" --> rA
    pB -- "PSYNC stream" --> rB
    pC -- "PSYNC stream" --> rC
    pA <-. "gossip" .-> pB
    pB <-. "gossip" .-> pC
    pC <-. "gossip" .-> rA
    prom[Prometheus] -. "/metrics" .-> pA & pB & pC
```

Inside one node:

```mermaid
flowchart TB
    conn[TCP connection] --> rd[RESP reader<br/>arrays + inline, pipelined]
    rd --> disp[dispatch: arity, READONLY check]
    disp --> route{router: does this<br/>node own the key?}
    route -- "no" --> moved[-MOVED slot host:port]
    route -- "yes" --> cmd[command handler]
    cmd --> store[(store: 64 lock shards<br/>map + LRU list + TTL index)]
    store -- "effects, under shard lock,<br/>with per-shard seq numbers" --> repl[replication manager]
    repl --> replicas[replica streams]
    expiry[active expiry sampler] --> store
    gossip[gossip + failure detector] --> view[cluster view:<br/>ring, primaries, replicas]
    view --> route
    view --> rebal[rebalancer: migrate keys<br/>this node no longer owns]
    rebal --> store
    store -. stats .-> metrics[Prometheus collector]
```

| Package | Responsibility |
|---|---|
| `internal/resp` | RESP2 reader (arrays, inline commands with quotes) and writer; fuzzed |
| `internal/store` | sharded keyspace, LRU + memory accounting, eviction, lazy/active expiry, effect stream |
| `internal/ring` | consistent-hash ring with virtual nodes over Redis hash slots, hash tags |
| `internal/server` | TCP server, pipelining, command table, routing (MOVED/CROSSSLOT), INFO |
| `internal/cluster` | gossip membership, failure detection, failover, rebalancing, `CLUSTER *` |
| `internal/replication` | PSYNC full sync + change stream, backlog + partial resync, ACK lag, `REPLICAOF`, `ROLE` |
| `internal/metrics` | Prometheus counters, latency histograms, scrape-time gauges |
| `internal/node` | wires a process together (used by the binary and integration tests) |
| `internal/clock` | cached millisecond clock (one atomic load instead of a clock read per command) |
| `internal/loadgen` | load generator core: workers, uniform/Zipf keys, log-linear latency histogram |
| `pkg/client` | Go SDK with client-side ring routing, redirects and retries |
| `cmd/dcache`, `cmd/dcache-bench` | the server binary and the SDK-based load generator |

## Design decisions

**Ring over hash slots.** A key's position on the ring is its Redis Cluster
slot (`CRC16(key or {hash tag}) mod 16384`) shifted to `slot << 50`, so slots sit
in order around the circle and each virtual node owns a contiguous slot range.
It is still a consistent-hash ring (shards are placed by hashing
`shard#i`, adding a shard moves about 1/N of the keys, and only to the new
shard), but ownership becomes a precomputed 16384-entry table (O(1) lookup)
and the layout can be published as `CLUSTER SLOTS`, which is what made
off-the-shelf Redis Cluster clients work without any dcache code. Hash tags
give multi-key commands the same guarantee as in Redis Cluster.

**Effects, not commands, are replicated.** Every store mutation (including
evictions and expirations) is reported as the full resulting state of the key:
`SET k v PXAT <absolute ms>` or `DEL k`. That makes the stream idempotent,
keeps TTLs exact on replicas regardless of lag, and lets the primary alone
decide evictions (replicas ignore `maxmemory`, like Redis'
`replica-ignore-maxmemory`).

**Full sync without stopping writes.** A new replica's stream buffer is
registered first; then each lock shard is copied under its own lock together
with that shard's effect sequence number. Effects already contained in a
shard's copy (sequence at or below the copy's) are skipped, newer ones are
sent after the snapshot. Writes to other shards never wait, and the replica
ends up exactly equal to the primary (tested under concurrent writers).
After the splice the primary sends `DCACHE.SYNCED <offset>`, and from then on
the stream is byte for byte the primary's replication stream.

**Partial resync from a backlog.** Every byte of the stream has an offset
under the primary's replication ID (`master_repl_offset`), and the latest
1 MiB (`--repl-backlog-size`) is kept in a ring buffer. A replica remembers
the ID and offset it reached; after a link drop it sends
`PSYNC <replid> <offset>`, and if that offset is still in the ring the
primary replies `+CONTINUE` and sends only the missing bytes. Heartbeat PINGs
travel through the backlog, so offsets on both sides advance identically and
lag is reported in bytes of stream (`master_repl_offset - ack`). As in Redis, a
backlog overrun or an unknown ID falls back to a full sync.

**Failover without a full resync (Redis' `replid2`).** Losing a primary used to
make every other replica of the shard copy the whole keyspace from the promoted
one, right when that node takes over the traffic. Now a replica writes the
stream it applies into its own backlog, under the primary's replication ID. When
promoted it starts a new ID, because its data diverges from there, but keeps the
old one as a second ID that is valid up to the offset it had reached. The other
replicas ask to continue the old history, receive only the bytes they miss, and
learn the new ID from `+CONTINUE <new id>`. A replica that is *ahead* of the
promoted one holds writes the new history never had, so it is refused and
full-syncs. With 200k keys of 100 bytes and 1,000 writes during the switch, on
loopback:

| After a failover | Time to be in sync | Bytes sent per replica |
|---|---:|---:|
| full sync (before) | 273 ms | 27.4 MB |
| continue from the promoted replica | 2.4 ms | 134 KB |

(`go test ./internal/replication -run '^$' -bench ResyncAfterFailover`)

**WAIT: knowing that a write has a second copy.** Replication is asynchronous, so
an `OK` alone says nothing about a crash one millisecond later. After `WAIT 1 1000`
answers `1`, a replica has every write the client made on that connection, and
since failover promotes the replica that is furthest in the primary's history, the
writes survive the loss of the primary as long as a replica that confirmed them does.

- `WAIT` compares the replicas' acknowledged offsets with the offset after the last
  write. Replicas acknowledge once a second, which is too slow to wait for, so
  `WAIT` sends a `PING` down the stream and replicas answer that at once: `SET` plus
  `WAIT 1` takes 86 µs on loopback
  (`go test ./internal/replication -run '^$' -bench 'Wait$'`). One `PING` serves
  all clients that wait for the same offset. Redis uses `REPLCONF GETACK` for this,
  but replicas of an older dcache version would reject an unknown command and
  resync; to a `PING` they just answer later.
- The target may include writes of other clients, but it is fixed when `WAIT`
  starts, so a busy node does not hold anybody up.
- A primary that is demoted ends the wait with `-UNBLOCKED`. The same error comes if it
  was demoted *and promoted again* between the write and the `WAIT`: the write may
  have been dropped in between, although the replicas are in step. `SetSync` then
  writes the value again.
- A blocked client that disconnects is noticed at once, also with timeout 0.

It is not consensus: a `WAIT` that times out does not undo the write, and a
partition can still produce two primaries, of which one loses its writes.

**Approximated LRU.** Each of 64 lock shards keeps an exact LRU list; when
memory is over the limit, the evictor samples the LRU tails of 5 random
shards and evicts the oldest one. This is the same idea as Redis' sampled
LRU, keeps every lock shard-local and costs O(1) per eviction.

**Active expiry like Redis.** Every 100 ms each shard samples 20 keys that
have a TTL and deletes the expired ones, repeating while more than a quarter
of a sample was expired (bounded per cycle). Lazy expiry on access covers the
rest.

**Gossip membership.** Each node bumps a heartbeat counter every 500 ms and
pushes its member table to two random peers, which merge by keeping the newer
entry (`incarnation`, then heartbeat; the incarnation is the process start time,
so a restarted node wins over its old self). A member silent for 3 s is dead
(its shard leaves the ring if no replica can take over); dead members are not gossiped, so they fade out. A
graceful shutdown gossips `left` to every peer at once.

**Failover with epochs.** Members are grouped into shards; the shard's primary
is the alive primary with the highest epoch. If a shard has no primary for
1 s, a replica promotes itself with `epoch = max seen + 1` (at once
if the primary left gracefully), or `+ 2` if it has a complete copy, so that after
a partition it wins against one that was promoted with nothing. Replicas gossip their replication ID and
offset, and compare them directly with each other before anyone promotes: the
one furthest in the lost primary's history wins (ties go to the lowest ID), which
loses the fewest acknowledged writes and lets the others continue from it. A
primary that leaves gracefully stops its heartbeats first, so the offsets being
compared stand still. A recovered old primary sees the higher
epoch, demotes itself, flushes and resyncs from the new primary.

**A primary that restarts faster than anybody notices.** It is back within the
3 s, in its old role and epoch, with an empty store, so nothing looks like a
failover. Its replicas must not copy that emptiness. Each remembers whose history
its data is from (primary and epoch), refuses a full sync from the same primary
in the same epoch under another replication ID, and gossips that origin. The
restarted primary sees it and steps down, and the replica takes over as after a
crash. So that no write is accepted only to be lost with that step, a node
answers `CLUSTERDOWN` until its first round of gossip is over, usually a
millisecond after the start. Replication IDs begin with the time they were made, so if some replicas
follow the old run and some the new one, the old one wins.

**A shutdown loses nothing.** After SIGTERM a primary goes on until one of its replicas follows it (a replica that was
restarted a moment ago has nothing yet), then takes no more writes, waits until that replica has every
byte, and only then says goodbye. Without a replica, or if none gets there in half of the time that is left, it moves its
keys to the other shards, and tries again when that fails. A replica leaves at once, unless its primary is gone
and nobody else has the data; then it does the same as a primary. So a rolling restart may go on as soon as
the restarted node is known to the cluster again. All of this takes milliseconds on a small cluster, but give
the process its 30 s before it is killed: Docker allows 10 s by default, which `docker-compose.yml` changes.

**Rebalancing with NX restores.** After every view change (and every 10 s as
a safety net) a primary scans its keys and pipelines any key it no longer
owns to the owner with `DCACHE.RESTORE key expire-at value`, which only sets
the key if the owner does not have it yet, so a value written on the new
owner after the ring changed is never overwritten. The local copy is then
deleted only if it was not modified in the meantime, and only if this node is
still a primary: a deposed one may already have replaced its keys by a copy of
the new primary's. A node only accepts keys that it serves, and keeps those that it serves by the
time of the reply. Otherwise two nodes that disagree about the owner for a moment could send each other the same
key, and both would delete it.

A shard whose primary is gone stays on the ring as long as it has a replica to
take over, and its keys answer `CLUSTERDOWN` until then. If they moved to other
shards for these seconds, a write accepted there would come back to a promoted
replica that still has the older value, and lose against it.

**A cached clock on the request path.** The store needs the time on every
command (TTL checks, LRU access stamps), and a CPU profile of the pipelined
benchmark showed clock reads at about 10% of the time on this VM. Like Redis,
which caches `mstime()` per event-loop iteration, the store reads a
millisecond clock that a goroutine refreshes every millisecond (an atomic load,
~1 ns versus ~60 ns for `time.Now()` here), and the server reads the real
clock once per command for its latency histogram, measuring each command from
the end of the previous one in a pipelined batch. Together they cut about 11%
off `BenchmarkPipelinedSetGet` (interleaved A/B runs on the same VM; absolute
numbers on this shared VM move by more than that between sessions). The cost is that TTLs are judged against a clock
that may lag by a millisecond or so, well inside Redis' own expiry precision.

**SDK retries during failover.** While a primary is being replaced, a slot can
move more than once before the client's topology catches up (old primary
gone, `CLUSTERDOWN`, then the promoted replica). The SDK follows each `MOVED`
immediately and retries I/O errors and `CLUSTERDOWN` against a refreshed
topology with 10 ms doubling backoff, up to `MaxRetries` (default 4). With
only one redirect followed, a 4-minute failover run under load saw 7 failed
requests out of 11M; with the retry loop the same run saw none. Like any Redis
client, a write whose connection broke mid-request may be applied twice, so
retried `INCR`s are at-least-once.

### Consistency trade-offs (it is a cache)

- Replication is asynchronous: a primary crash can lose its last
  acknowledged writes unless the client confirmed them with `WAIT`, and replica reads (`READONLY`) can be slightly stale.
- Failure detection has no quorum, so a network partition can produce two
  primaries for a shard until it heals; the higher epoch then wins and the
  other side's writes are discarded.
- During rebalancing a key deleted on its new owner can be resurrected by an
  in-flight migration of the old value, and multi-key `MSETNX` is not atomic
  across lock shards.
- A primary that comes back as a replica always starts with a full sync, even
  if it wrote nothing after the failover.

## Configuration

Every flag has a `DCACHE_*` environment variable; flags win. `dcache -h`
lists them all.

| Flag / env | Default | Meaning |
|---|---|---|
| `--addr` / `DCACHE_ADDR` | `:6379` | RESP listen address |
| `--advertise-addr` / `DCACHE_ADVERTISE_ADDR` | hostname:port | address peers and clients are redirected to |
| `--node-id` / `DCACHE_NODE_ID` | hostname | unique node name |
| `--maxmemory` / `DCACHE_MAXMEMORY` | `0` (unlimited) | e.g. `256mb`, `2gb` |
| `--maxmemory-policy` / `DCACHE_MAXMEMORY_POLICY` | `allkeys-lru` | or `noeviction` |
| `--cluster` / `DCACHE_CLUSTER` | `false` | enable cluster mode |
| `--seeds` / `DCACHE_SEEDS` | | comma-separated peers to join through |
| `--shard` / `DCACHE_SHARD` | node ID | shard this node serves |
| `--role` / `DCACHE_ROLE` | `primary` | `replica` to join a shard as a replica |
| `--replicaof` / `DCACHE_REPLICAOF` | | standalone replication from `host:port` |
| `--repl-backlog-size` / `DCACHE_REPL_BACKLOG_SIZE` | `1mb` | stream history kept for partial resync, `0` disables (max `1gb`) |
| `--vnodes` / `DCACHE_VNODES` | `160` | virtual nodes per shard |
| `--gossip-interval`, `--fail-timeout` | `500ms`, `3s` | membership timing |
| `--metrics-addr` / `DCACHE_METRICS_ADDR` | `:9121` | Prometheus `/metrics` and `/healthz` |
| `--shards`, `--maxclients` | `64`, `10000` | lock shards, client limit |
| `--log-level`, `--log-format` | `info`, `text` | `json` for structured logs |

## Metrics

`/metrics` on the metrics port exposes, per node: `dcache_commands_total{cmd}`,
`dcache_command_duration_seconds{cmd}` (histogram), `dcache_keys`,
`dcache_used_memory_bytes`, `dcache_maxmemory_bytes`,
`dcache_keyspace_hits_total` / `misses_total`, `dcache_evicted_keys_total`,
`dcache_expired_keys_total`, `dcache_connected_clients`,
`dcache_cluster_alive_members`, `dcache_cluster_shards`,
`dcache_cluster_is_primary`, `dcache_cluster_keys_migrated_total`,
`dcache_cluster_failovers_total`, `dcache_replication_connected_replicas`,
`dcache_replication_max_lag_bytes`, `dcache_replication_link_up`,
`dcache_replication_offset_bytes`, `dcache_replication_full_syncs_total`,
`dcache_replication_partial_syncs_total` (and `served_*` on primaries), plus Go
runtime and process metrics. `INFO` reports the same figures in Redis format.

`docker compose --profile monitoring up -d` also starts Grafana on
<http://localhost:3000> (anonymous viewer) with a provisioned dashboard,
[deploy/grafana/dashboards/dcache.json](deploy/grafana/dashboards/dcache.json):
throughput, hit ratio, per-command p99, memory against `maxmemory`, evictions
and expirations, which node is primary over time, replication lag, and
failover / rebalancing events (screenshot at the top).

## Benchmarks

`bench/run.sh` starts a real Redis and dcache side by side and runs
`redis-benchmark` against both, single node and as 3-shard clusters (Redis
Cluster vs dcache cluster, both driven by `redis-benchmark --cluster`).
Latest run ([bench/results.md](bench/results.md)), 200k requests per test,
50 clients, 64-byte values, everything (servers and load generator) on one
4-CPU VM, so absolute numbers are modest and noisy:

| Target | Test | Requests/s | p50 ms | p99 ms |
|---|---|---:|---:|---:|
| Redis 7.0, pipeline 1 | SET | 113,960 | 0.239 | 0.543 |
| dcache, pipeline 1 | SET | 117,509 | 0.231 | 0.663 |
| Redis 7.0, pipeline 1 | GET | 118,554 | 0.231 | 0.551 |
| dcache, pipeline 1 | GET | 122,624 | 0.223 | 0.543 |
| Redis 7.0, pipeline 16 | SET | 564,972 | 1.319 | 2.367 |
| dcache, pipeline 16 | SET | 754,717 | 0.751 | 5.895 |
| Redis 7.0, pipeline 16 | GET | 657,895 | 1.151 | 1.495 |
| dcache, pipeline 16 | GET | 980,392 | 0.655 | 3.631 |
| Redis Cluster x3, pipeline 16 | GET | 800,000 | 0.383 | 1.215 |
| dcache cluster x3, pipeline 16 | GET | 796,813 | 0.399 | 4.703 |

What the numbers say: without pipelining both are bound by per-request
syscalls and land in the same range. With pipelining dcache's
throughput passes single-threaded Redis because its 64 lock shards let all
cores execute commands, but its p99 is several times higher (Go scheduler and
GC pauses versus Redis' single event loop). The full table, including INCR
and MSET, is in [bench/results.md](bench/results.md).

Request-path work so far: the RESP decoder reads command arrays straight
into the argument slice and returns lines as slices of the read buffer, which
took `ReadCommand` from 9 to 4 allocations per `SET` (459 to 167 ns) and the
in-process pipelined benchmark (`BenchmarkPipelinedSetGet`, 16 commands per
round trip over loopback) from 136 to 64 allocations and about 940 to 690 ns
per command. The remaining allocations are the argument bytes themselves,
which `SET` keeps as the stored value.

Go micro-benchmarks: `go test ./internal/... -run '^$' -bench .`

### Through the Go SDK (`dcache-bench`)

`dcache-bench` drives the cluster through the SDK (direct routing, no
redirects) with a read/write mix and reports percentiles from a log-linear
histogram (1.6% precision). 32 clients, 100k keys prefilled, 64-byte values,
20 s per row, same 4-CPU VM running the servers and the load generator:

| Setup | Workload | ops/s | p50 µs | p99 µs | p99.9 µs |
|---|---|---:|---:|---:|---:|
| 1 node | 90% GET, uniform | 116,142 | 207 | 1,343 | 3,572 |
| 1 node | 90% GET, Zipf 1.1 | 116,365 | 205 | 1,360 | 3,408 |
| 1 node | 50% GET, uniform | 114,536 | 209 | 1,327 | 3,604 |
| 3 nodes, local processes | 90% GET, uniform | 83,153 | 295 | 1,622 | 3,342 |
| 3 nodes, local processes | 90% GET, Zipf 1.1 | 87,773 | 274 | 1,524 | 3,211 |
| 3 nodes, local processes | 50% GET, uniform | 85,684 | 287 | 1,507 | 3,277 |
| compose: 3 primaries + 3 replicas | 90% GET, uniform | 56,992 | 389 | 2,523 | 4,719 |
| compose: 3 primaries + 3 replicas | 90% GET, Zipf 1.1 | 55,260 | 401 | 2,687 | 4,981 |
| compose: 3 primaries + 3 replicas | 50% GET, uniform | 49,968 | 459 | 2,884 | 5,243 |

This is a cost-of-distribution measurement, not a scaling one: every setup
shares the same 4 CPUs, so adding nodes adds gossip, per-node goroutines and,
in compose, Docker bridge networking and replication traffic (visible in the
50% write row) without adding hardware. On separate machines each shard brings
its own CPUs and the SDK spreads requests across them. Skew barely matters
because 64 lock shards per node keep hot keys from serialising. Reproduce
with `docker compose run --rm bench ...` or `go run ./cmd/dcache-bench -seeds
host:port -json`.

## Testing

```bash
go test -race ./...                       # unit + integration (real TCP clusters in-process)
go test ./internal/resp -fuzz FuzzReadCommand
go test ./internal/resp -fuzz FuzzCommandArrayMatchesReadValue
./scripts/compose-smoke.sh                # 6-node docker cluster end to end
./bench/run.sh                            # benchmarks vs Redis
docker compose run --rm bench             # SDK load generator against the compose cluster
```

Highlights: go-redis and the real `redis-cli` binary are used as test
clients; replication is checked to produce an identical keyspace under
concurrent writes, with TTLs and evictions; cluster tests run go-redis'
`ClusterClient` against 3 nodes, add a node and check that keys migrate with
their TTLs and none are lost, shut a node down and check its keys are handed
off, and kill a primary to check its replica takes over with the data and the
old primary rejoins as a replica. With three replicas, a crash must promote the
one that has the last writes and the others must follow it without a second full
sync, also when the replica is promoted while clients are writing. Another test kills
the primary right after `WAIT` and expects every confirmed write on all replicas.

## Project status

See [PROGRESS.md](PROGRESS.md) for what is done and what is next.
