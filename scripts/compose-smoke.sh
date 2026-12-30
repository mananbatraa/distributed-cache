#!/usr/bin/env bash
# End-to-end check of the docker-compose cluster: routing with redis-cli -c,
# replication to every replica, redis-benchmark in cluster mode, and
# automatic failover when a primary is killed.
set -euo pipefail
cd "$(dirname "$0")/.."

cli() { docker compose run --rm -T cli redis-cli "$@" 2>/dev/null; }
fail() { echo "FAIL: $*" >&2; docker compose logs --tail 50 >&2; exit 1; }
wait_for() { # wait_for <description> <command...>
  local what=$1; shift
  for _ in $(seq 1 60); do
    if "$@" >/dev/null 2>&1; then return 0; fi
    sleep 1
  done
  fail "timed out waiting for $what"
}

docker compose up -d --no-build node1 node2 node3 replica1 replica2 replica3
wait_for "cluster of 3 shards" bash -c '[ "$(docker compose run --rm -T cli redis-cli -h node1 cluster info 2>/dev/null | tr -d "\r" | grep cluster_size)" = "cluster_size:3" ]'

echo "--- routing"
for i in $(seq 1 200); do echo "SET smoke:$i $i"; done | docker compose run --rm -T cli redis-cli -c -h node1 >/dev/null 2>&1
[ "$(cli -c -h node3 GET smoke:123 | tr -d '\r')" = "123" ] || fail "GET through node3"
[ "$(cli -c -h node2 INCR counter | tr -d '\r')" = "1" ] || fail "INCR"

echo "--- replication"
total=0
for n in node1 node2 node3; do
  k=$(cli -h $n DBSIZE | tr -d '\r'); total=$((total + k))
done
[ "$total" -ge 201 ] || fail "expected 201 keys across primaries, got $total"
for i in 1 2 3; do
  wait_for "replica$i in sync" bash -c "[ \"\$(docker compose run --rm -T cli redis-cli -h replica$i dbsize 2>/dev/null | tr -d '\r')\" = \"\$(docker compose run --rm -T cli redis-cli -h node$i dbsize 2>/dev/null | tr -d '\r')\" ]"
done

for n in node1 node2 node3; do
  [ "$(cli -h $n WAIT 1 5000 | tr -d '\r')" = "1" ] || fail "WAIT on $n"
done

echo "--- redis-benchmark --cluster"
docker compose run --rm -T cli redis-benchmark --cluster -h node1 -t set,get -n 20000 -q 2>/dev/null | tr '\r' '\n' | grep -E '^(SET|GET):' | grep 'requests per second' || fail "benchmark"

echo "--- failover"
docker compose kill node1 >/dev/null
wait_for "replica1 promoted" bash -c 'docker compose run --rm -T cli redis-cli -h node2 cluster nodes 2>/dev/null | grep -q "^replica1 .* master "'
[ "$(cli -c -h node2 GET smoke:123 | tr -d '\r')" = "123" ] || fail "data lost after failover"
docker compose start node1 >/dev/null
wait_for "node1 rejoins as replica" bash -c 'docker compose run --rm -T cli redis-cli -h node2 cluster nodes 2>/dev/null | grep -q "^node1 .* slave replica1 "'

echo "compose smoke test passed"
