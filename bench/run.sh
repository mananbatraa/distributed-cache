#!/usr/bin/env bash
# Benchmarks dcache against a real Redis on the same machine with
# redis-benchmark. Both servers run without persistence; dcache runs with
# metrics enabled (its normal configuration).
#
#   ./bench/run.sh            # single node and 3-shard cluster, prints markdown
#   REQUESTS=500000 CLIENTS=100 ./bench/run.sh
#
# Requires redis-server, redis-cli and redis-benchmark on PATH.
set -euo pipefail
cd "$(dirname "$0")/.."

REQUESTS=${REQUESTS:-200000}
CLIENTS=${CLIENTS:-50}
TESTS=${TESTS:-set,get,incr,mset}
VALUE=${VALUE:-64}
WORK=$(mktemp -d)
PIDS=()
cleanup() { for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done; rm -rf "$WORK"; }
trap cleanup EXIT

go build -o "$WORK/dcache" ./cmd/dcache

wait_port() { for _ in $(seq 1 100); do redis-cli -p "$1" ping >/dev/null 2>&1 && return 0; sleep 0.1; done; echo "port $1 not ready" >&2; exit 1; }

# bench <label> <redis-benchmark args...>: prints "| label | test | rps | p50 | p99 |" rows.
bench() {
  local label=$1; shift
  redis-benchmark "$@" -n "$REQUESTS" -c "$CLIENTS" -d "$VALUE" -t "$TESTS" -r 100000 --csv 2>/dev/null |
    tail -n +2 | tr -d '"' |
    awk -F, -v l="$label" '$2 + 0 > 0 { printf "| %s | %s | %\047.0f | %.3f | %.3f |\n", l, $1, $2, $5, $7 }'
}

echo "Machine: $(nproc) CPUs, $(uname -sr); $(redis-server --version | awk '{print $1, $3}'); $(go version | awk '{print $3}')"
echo "Requests: $REQUESTS per test, $CLIENTS clients, ${VALUE}-byte values, random keys from 100k"
echo
echo "| Target | Test | Requests/s | p50 ms | p99 ms |"
echo "|---|---|---:|---:|---:|"

# --- single node ---------------------------------------------------------
redis-server --port 7400 --save "" --appendonly no --daemonize no >/dev/null 2>&1 &
PIDS+=($!)
"$WORK/dcache" --addr 127.0.0.1:7401 --metrics-addr 127.0.0.1:9401 --log-level error 2>/dev/null &
PIDS+=($!)
wait_port 7400; wait_port 7401
for P in 1 16; do
  bench "Redis, pipeline $P" -p 7400 -P "$P"
  bench "dcache, pipeline $P" -p 7401 -P "$P"
done

# --- 3-shard clusters ----------------------------------------------------
if [ "${CLUSTER:-1}" = 1 ]; then
  for port in 7410 7411 7412; do
    mkdir -p "$WORK/r$port"
    redis-server --port $port --dir "$WORK/r$port" --cluster-enabled yes --save "" --appendonly no >/dev/null 2>&1 &
    PIDS+=($!)
  done
  for port in 7410 7411 7412; do wait_port $port; done
  redis-cli --cluster create 127.0.0.1:7410 127.0.0.1:7411 127.0.0.1:7412 --cluster-yes >/dev/null 2>&1
  for _ in $(seq 1 50); do redis-cli -p 7410 cluster info | grep -q cluster_state:ok && break; sleep 0.2; done

  seeds=127.0.0.1:7420
  for i in 0 1 2; do
    port=$((7420 + i))
    "$WORK/dcache" --cluster=true --addr 127.0.0.1:$port --advertise-addr 127.0.0.1:$port --node-id "n$i" --seeds $seeds \
      --metrics-addr 127.0.0.1:$((9420 + i)) --log-level error 2>/dev/null &
    PIDS+=($!)
  done
  for i in 0 1 2; do wait_port $((7420 + i)); done
  for _ in $(seq 1 100); do redis-cli -p 7420 cluster info | grep -q cluster_size:3 && break; sleep 0.1; done

  for P in 1 16; do
    bench "Redis Cluster x3, pipeline $P" --cluster -p 7410 -P "$P"
    bench "dcache cluster x3, pipeline $P" --cluster -p 7420 -P "$P"
  done
fi
