package node

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mananbatraa/distributed-cache/internal/config"
	"github.com/mananbatraa/distributed-cache/internal/store"
)

func baseConfig(id string) *config.Config {
	return &config.Config{
		Addr:           "127.0.0.1:0",
		NodeID:         id,
		Shard:          id,
		Role:           "primary",
		Shards:         8,
		VNodes:         32,
		MaxClients:     1000,
		Policy:         store.AllKeysLRU,
		GossipInterval: 50 * time.Millisecond,
		FailTimeout:    time.Second,
		ReplBacklog:    1 << 20,
	}
}

func start(t *testing.T, cfg *config.Config) *Node {
	t.Helper()
	n, err := Start(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Kill)
	return n
}

func client(t *testing.T, addr string) *redis.Client {
	t.Helper()
	c := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func clusterClient(t *testing.T, addrs ...string) *redis.ClusterClient {
	t.Helper()
	c := redis.NewClusterClient(&redis.ClusterOptions{Addrs: addrs, MaxRedirects: 8})
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func eventually(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func TestStandaloneReplication(t *testing.T) {
	ctx := context.Background()
	primary := start(t, baseConfig("p"))
	pc := client(t, primary.Addr())
	for i := range 500 {
		pc.Set(ctx, fmt.Sprint("before:", i), i, 0)
	}
	pc.Set(ctx, "ttl", "v", time.Hour)

	rcfg := baseConfig("r")
	rcfg.ReplicaOf = primary.Addr()
	replica := start(t, rcfg)
	rc := client(t, replica.Addr())

	eventually(t, 5*time.Second, "full sync", func() bool { return replica.Store.Len() == 501 })
	for i := range 200 {
		pc.Set(ctx, fmt.Sprint("after:", i), i, 0)
	}
	pc.Del(ctx, "before:0")
	pc.Incr(ctx, "ctr")
	pc.Expire(ctx, "before:1", 30*time.Second)
	eventually(t, 5*time.Second, "stream catch-up", func() bool {
		v, _ := rc.Get(ctx, "after:199").Result()
		return v == "199"
	})
	// The same number of keys is not enough: one was deleted and another one added.
	eventually(t, 5*time.Second, "keyspaces equal", func() bool {
		return replica.Store.Len() == primary.Store.Len() && replica.Replication.Offset() == primary.Replication.Offset()
	})
	if _, err := rc.Get(ctx, "before:0").Result(); !errors.Is(err, redis.Nil) {
		t.Fatal("delete not replicated")
	}
	if d, _ := rc.TTL(ctx, "before:1").Result(); d <= 0 || d > 30*time.Second {
		t.Fatalf("TTL not replicated: %v", d)
	}
	if v, _ := rc.Get(ctx, "ctr").Result(); v != "1" {
		t.Fatal("INCR not replicated")
	}
	if err := rc.Set(ctx, "x", "y", 0).Err(); err == nil || !strings.HasPrefix(err.Error(), "READONLY") {
		t.Fatalf("replica accepted a write: %v", err)
	}
	pinfo, _ := pc.Info(ctx, "replication").Result()
	if !strings.Contains(pinfo, "connected_slaves:1") {
		t.Fatalf("primary INFO: %s", pinfo)
	}
	eventually(t, 5*time.Second, "replica link up", func() bool {
		info, _ := rc.Info(ctx, "replication").Result()
		return strings.Contains(info, "master_link_status:up") && strings.Contains(info, "role:slave")
	})
	// Once caught up, the replica's offset equals the primary's.
	eventually(t, 5*time.Second, "offsets agree", func() bool {
		pinfo, _ := pc.Info(ctx, "replication").Result()
		rinfo, _ := rc.Info(ctx, "replication").Result()
		off := "master_repl_offset:" + strconv.FormatInt(primary.Replication.Offset(), 10)
		return strings.Contains(pinfo, off) && strings.Contains(pinfo, "repl_backlog_size:1048576") &&
			strings.Contains(rinfo, "slave_repl_offset:"+strconv.FormatInt(primary.Replication.Offset(), 10))
	})

	// Promote the replica.
	if err := rc.Do(ctx, "REPLICAOF", "NO", "ONE").Err(); err != nil {
		t.Fatal(err)
	}
	if err := rc.Set(ctx, "x", "y", 0).Err(); err != nil {
		t.Fatalf("promoted replica rejects writes: %v", err)
	}
}

func TestReplicaResyncsAfterPrimaryRestart(t *testing.T) {
	ctx := context.Background()
	pcfg := baseConfig("p")
	primary := start(t, pcfg)
	addr := primary.Addr()
	rcfg := baseConfig("r")
	rcfg.ReplicaOf = addr
	replica := start(t, rcfg)
	pc := client(t, addr)
	pc.Set(ctx, "a", "1", 0)
	eventually(t, 5*time.Second, "sync", func() bool { return replica.Store.Exists("a") == 1 })

	primary.Kill()
	pcfg2 := baseConfig("p")
	pcfg2.Addr = addr // same port
	var p2 *Node
	eventually(t, 5*time.Second, "restart on same port", func() bool {
		n, err := Start(pcfg2, nil)
		if err != nil {
			return false
		}
		p2 = n
		return true
	})
	t.Cleanup(p2.Kill)
	pc2 := client(t, addr)
	pc2.Set(ctx, "b", "2", 0)
	// The new primary is empty except for b: the replica must mirror that.
	eventually(t, 10*time.Second, "resync", func() bool {
		return replica.Store.Exists("b") == 1 && replica.Store.Exists("a") == 0
	})
}

func TestReplicaEvictionMirrorsPrimary(t *testing.T) {
	ctx := context.Background()
	pcfg := baseConfig("p")
	pcfg.MaxMemory = 64 * 1024
	primary := start(t, pcfg)
	rcfg := baseConfig("r")
	rcfg.MaxMemory = 64 * 1024
	rcfg.ReplicaOf = primary.Addr()
	replica := start(t, rcfg)
	eventually(t, 5*time.Second, "link", func() bool { return replica.Replication.Stats().LinkUp })
	pc := client(t, primary.Addr())
	val := strings.Repeat("x", 200)
	for i := range 2000 {
		pc.Set(ctx, fmt.Sprint("k", i), val, 0)
	}
	if primary.Store.Stats().Evicted == 0 {
		t.Fatal("expected evictions on the primary")
	}
	eventually(t, 5*time.Second, "replica mirrors evictions", func() bool {
		return replica.Store.Len() == primary.Store.Len() && replica.Store.Exists("k1999") == 1
	})
	if replica.Store.Stats().Evicted != 0 {
		t.Fatal("replica must not evict on its own")
	}
}

func startCluster(t *testing.T, ids ...string) []*Node {
	t.Helper()
	var nodes []*Node
	var seeds []string
	for _, id := range ids {
		cfg := baseConfig(id)
		cfg.Cluster = true
		cfg.Seeds = seeds
		n := start(t, cfg)
		nodes = append(nodes, n)
		if len(seeds) == 0 {
			seeds = []string{n.Addr()}
		}
	}
	waitConverged(t, nodes, len(ids))
	return nodes
}

func waitConverged(t *testing.T, nodes []*Node, shards int) {
	t.Helper()
	eventually(t, 10*time.Second, fmt.Sprintf("%d shards on every ring", shards), func() bool {
		for _, n := range nodes {
			if n.Cluster.View().Ring.Len() != shards {
				return false
			}
		}
		return true
	})
}

func totalKeys(nodes []*Node) int {
	n := 0
	for _, nd := range nodes {
		n += nd.Store.Len()
	}
	return n
}

func TestClusterWithGoRedisClusterClient(t *testing.T) {
	ctx := context.Background()
	nodes := startCluster(t, "n1", "n2", "n3")
	cc := clusterClient(t, nodes[0].Addr())
	for i := range 1000 {
		if err := cc.Set(ctx, fmt.Sprint("user:", i), i, 0).Err(); err != nil {
			t.Fatalf("set %d: %v", i, err)
		}
	}
	for i := range 1000 {
		if v, err := cc.Get(ctx, fmt.Sprint("user:", i)).Result(); err != nil || v != fmt.Sprint(i) {
			t.Fatalf("get %d: %q %v", i, v, err)
		}
	}
	// Keys are spread over all nodes and stored exactly once.
	if total := totalKeys(nodes); total != 1000 {
		t.Fatalf("stored %d copies of 1000 keys", total)
	}
	for _, n := range nodes {
		if n.Store.Len() < 150 {
			t.Fatalf("node %s holds only %d keys", n.Config.NodeID, n.Store.Len())
		}
	}
	// Hash tags keep multi-key commands on one node.
	if err := cc.MSet(ctx, "{order:7}:items", "3", "{order:7}:total", "42").Err(); err != nil {
		t.Fatal(err)
	}
	if vals, err := cc.MGet(ctx, "{order:7}:items", "{order:7}:total").Result(); err != nil || fmt.Sprint(vals) != "[3 42]" {
		t.Fatalf("mget %v %v", vals, err)
	}
	// A plain client is redirected.
	plain := client(t, nodes[0].Addr())
	var moved bool
	for i := range 50 {
		err := plain.Get(ctx, fmt.Sprint("user:", i)).Err()
		if err != nil && strings.HasPrefix(err.Error(), "MOVED") {
			moved = true
			break
		}
	}
	if !moved {
		t.Fatal("expected a MOVED redirect for some key")
	}
	if err := plain.MGet(ctx, "user:1", "user:2", "user:3", "user:4").Err(); err == nil || !strings.HasPrefix(err.Error(), "CROSSSLOT") {
		t.Fatalf("expected CROSSSLOT, got %v", err)
	}
	info, _ := plain.Do(ctx, "CLUSTER", "INFO").Text()
	if !strings.Contains(info, "cluster_state:ok") || !strings.Contains(info, "cluster_size:3") {
		t.Fatalf("CLUSTER INFO: %s", info)
	}
	nodesTxt, _ := plain.Do(ctx, "CLUSTER", "NODES").Text()
	if strings.Count(nodesTxt, "master") != 3 || !strings.Contains(nodesTxt, "myself") {
		t.Fatalf("CLUSTER NODES: %s", nodesTxt)
	}
	shards, err := plain.ClusterShards(ctx).Result()
	if err != nil || len(shards) != 3 {
		t.Fatalf("CLUSTER SHARDS: %v %v", shards, err)
	}
}

func TestRebalanceOnJoinAndGracefulLeave(t *testing.T) {
	ctx := context.Background()
	nodes := startCluster(t, "n1", "n2")
	cc := clusterClient(t, nodes[0].Addr())
	const keys = 2000
	for i := range keys {
		if err := cc.Set(ctx, fmt.Sprint("k", i), i, time.Hour).Err(); err != nil {
			t.Fatal(err)
		}
	}
	cfg := baseConfig("n3")
	cfg.Cluster = true
	cfg.Seeds = []string{nodes[0].Addr()}
	n3 := start(t, cfg)
	nodes = append(nodes, n3)
	waitConverged(t, nodes, 3)
	eventually(t, 10*time.Second, "keys migrated to the new node", func() bool {
		return n3.Store.Len() > keys/5 && totalKeys(nodes) == keys
	})
	if n3.Store.Stats().KeysWithTTL != n3.Store.Len() {
		t.Fatal("TTL lost during migration")
	}
	// Every key is still readable, and only its owner has it.
	cc.ReloadState(ctx)
	for i := range keys {
		var v string
		var err error
		for range 20 {
			v, err = cc.Get(ctx, fmt.Sprint("k", i)).Result()
			if err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if v != fmt.Sprint(i) {
			t.Fatalf("k%d after join: %q %v", i, v, err)
		}
	}

	// n2 leaves gracefully: it hands its keys to the remaining nodes.
	sctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := nodes[1].Shutdown(sctx); err != nil {
		t.Fatalf("leave: %v", err)
	}
	rest := []*Node{nodes[0], nodes[2]}
	waitConverged(t, rest, 2)
	eventually(t, 10*time.Second, "all keys on remaining nodes", func() bool { return totalKeys(rest) == keys })
	if nodes[1].Store.Len() != 0 {
		t.Fatalf("leaving node kept %d keys", nodes[1].Store.Len())
	}
	if st := nodes[1].Cluster.Stats(); st.KeysMigrated == 0 {
		t.Fatal("leaving node migrated nothing")
	}
}

func TestFailoverPromotesReplicaAndOldPrimaryRejoinsAsReplica(t *testing.T) {
	ctx := context.Background()
	p1 := start(t, func() *config.Config {
		c := baseConfig("p1")
		c.Cluster, c.Shard = true, "s1"
		return c
	}())
	mk := func(id, shard, role string) *Node {
		c := baseConfig(id)
		c.Cluster, c.Shard, c.Role, c.Seeds = true, shard, role, []string{p1.Addr()}
		return start(t, c)
	}
	r1 := mk("r1", "s1", "replica")
	p2 := mk("p2", "s2", "primary")
	waitConverged(t, []*Node{p1, r1, p2}, 2)

	cc := clusterClient(t, p2.Addr())
	for i := range 500 {
		if err := cc.Set(ctx, fmt.Sprint("f", i), i, 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, 5*time.Second, "replica in sync", func() bool {
		return r1.Replication.Stats().LinkUp && r1.Store.Len() == p1.Store.Len() && p1.Store.Len() > 0
	})
	// Replica serves reads on READONLY connections and redirects otherwise.
	// CLUSTER SLOTS lists the replica after the primary for s1's ranges.
	slots, err := client(t, p2.Addr()).Do(ctx, "CLUSTER", "SLOTS").Slice()
	if err != nil || len(slots) == 0 {
		t.Fatalf("CLUSTER SLOTS: %v", err)
	}
	withReplica := 0
	for _, s := range slots {
		if len(s.([]any)) == 4 {
			withReplica++
		}
	}
	if withReplica == 0 {
		t.Fatal("no slot range lists a replica")
	}

	p1.Kill() // crash, no goodbye
	eventually(t, 10*time.Second, "replica promoted", func() bool {
		v := r1.Cluster.View()
		return v.IsPrimary() && p2.Cluster.View().Primaries["s1"].ID == "r1"
	})
	if r1.Server.ReadOnly() {
		t.Fatal("promoted replica is still read-only")
	}
	if r1.Cluster.Stats().Failovers != 1 {
		t.Fatal("failover not counted")
	}
	cc.ReloadState(ctx)
	for i := range 500 {
		var v string
		var err error
		for range 50 {
			if v, err = cc.Get(ctx, fmt.Sprint("f", i)).Result(); err == nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if v != fmt.Sprint(i) {
			t.Fatalf("f%d lost in failover: %q %v", i, v, err)
		}
	}

	// The old primary comes back (as configured: primary of s1, epoch 0),
	// sees r1's higher epoch and demotes itself to replica of r1.
	c := baseConfig("p1")
	c.Cluster, c.Shard, c.Seeds = true, "s1", []string{p2.Addr()}
	p1b := start(t, c)
	eventually(t, 10*time.Second, "old primary demoted and synced", func() bool {
		v := p1b.Cluster.View()
		return !v.IsPrimary() && v.Self.Role == "replica" && p1b.Replication.Stats().LinkUp &&
			p1b.Store.Len() == r1.Store.Len()
	})
}

// startShard starts a one-shard cluster: primary p with replicas r1, r2, r3.
func startShard(t *testing.T) (p *Node, replicas []*Node) {
	t.Helper()
	mk := func(id, role string, seeds ...string) *Node {
		c := baseConfig(id)
		c.Cluster, c.Shard, c.Role, c.Seeds = true, "s", role, seeds
		return start(t, c)
	}
	p = mk("p", "primary")
	for _, id := range []string{"r1", "r2", "r3"} {
		replicas = append(replicas, mk(id, "replica", p.Addr()))
	}
	eventually(t, 10*time.Second, "replicas in sync", func() bool {
		for _, r := range replicas {
			if len(r.Cluster.View().Alive) != 4 || !r.Replication.Stats().LinkUp {
				return false
			}
		}
		return true
	})
	return p, replicas
}

func set(t *testing.T, n *Node, key, val string) {
	t.Helper()
	if _, err := n.Store.Set(key, []byte(val), store.SetOptions{}); err != nil {
		t.Fatal(err)
	}
}

func TestCrashPromotesMostUpToDateReplicaAndOthersContinue(t *testing.T) {
	p, rs := startShard(t)
	for i := range 300 {
		set(t, p, fmt.Sprint("k", i), "v")
	}
	caughtUp := func(r *Node) bool { return r.Store.Len() == p.Store.Len() }
	eventually(t, 5*time.Second, "all caught up", func() bool { return caughtUp(rs[0]) && caughtUp(rs[1]) && caughtUp(rs[2]) })
	// r1 (which used to win by its ID) and r3 stop receiving; only r2 gets
	// the last acknowledged writes.
	rs[0].Replication.BecomeReplica("")
	rs[2].Replication.BecomeReplica("")
	for i := range 50 {
		set(t, p, fmt.Sprint("late", i), "v")
	}
	eventually(t, 5*time.Second, "r2 caught up", func() bool { return caughtUp(rs[1]) })
	p.Kill()

	eventually(t, 15*time.Second, "r2 promoted, others following", func() bool {
		for _, r := range rs {
			if r.Cluster.View().Primaries["s"].ID != "r2" {
				return false
			}
		}
		return rs[0].Replication.Stats().LinkUp && rs[2].Replication.Stats().LinkUp
	})
	eventually(t, 5*time.Second, "no acknowledged write lost", func() bool {
		return rs[0].Store.Len() == 350 && rs[1].Store.Len() == 350 && rs[2].Store.Len() == 350
	})
	for _, r := range []*Node{rs[0], rs[2]} {
		if st := r.Replication.Stats(); st.FullSyncs != 1 || st.PartialSyncs != 1 {
			t.Errorf("%s: %+v, want to continue without a full sync", r.Config.NodeID, st)
		}
		if n := r.Cluster.Stats().Failovers; n != 0 {
			t.Errorf("%s promoted itself %d times", r.Config.NodeID, n)
		}
	}
}

// A write that WAIT confirmed must survive the crash of the primary, although
// only one of three replicas has it and nothing else says which one.
func TestConfirmedWritesSurviveACrash(t *testing.T) {
	p, rs := startShard(t)
	rs[0].Replication.BecomeReplica("")
	rs[2].Replication.BecomeReplica("")
	ctx := context.Background()
	eventually(t, 5*time.Second, "one replica left", func() bool { return p.Replication.Stats().Replicas == 1 })
	cn := client(t, p.Addr()).Conn()
	defer cn.Close()
	for i := range 100 {
		if err := cn.Set(ctx, fmt.Sprint("k", i), "v", 0).Err(); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := cn.Wait(ctx, 1, 5*time.Second).Result(); err != nil || n != 1 {
		t.Fatalf("WAIT: %d, %v", n, err)
	}
	p.Kill() // at once
	eventually(t, 15*time.Second, "the other replicas have every confirmed write", func() bool {
		return rs[0].Cluster.View().Primaries["s"].ID == "r2" && rs[0].Store.Len() == 100 && rs[2].Store.Len() == 100
	})
}

func TestGracefulLeaveHandsOverWithoutFullSync(t *testing.T) {
	p, rs := startShard(t)
	for i := range 300 {
		set(t, p, fmt.Sprint("k", i), "v")
	}
	eventually(t, 5*time.Second, "all caught up", func() bool {
		return rs[0].Store.Len() == 300 && rs[1].Store.Len() == 300 && rs[2].Store.Len() == 300
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := p.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, "one primary, two replicas in sync", func() bool {
		id := rs[0].Cluster.View().Primaries["s"].ID
		up := 0
		for _, r := range rs {
			if r.Cluster.View().Primaries["s"].ID != id {
				return false
			}
			if r.Replication.Stats().LinkUp {
				up++
			}
		}
		return id != "" && up == 2
	})
	for _, r := range rs {
		if st := r.Replication.Stats(); st.FullSyncs != 1 || r.Store.Len() != 300 {
			t.Errorf("%s: %d keys, %+v, want no second full sync", r.Config.NodeID, r.Store.Len(), st)
		}
	}
}

func TestMetricsEndpoint(t *testing.T) {
	cfg := baseConfig("m")
	cfg.MetricsAddr = "127.0.0.1:0"
	n := start(t, cfg)
	c := client(t, n.Addr())
	ctx := context.Background()
	c.Set(ctx, "k", "v", 0)
	c.Get(ctx, "k")
	c.Get(ctx, "missing")
	resp, err := http.Get("http://" + n.MetricsAddr() + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	for _, want := range []string{
		`dcache_commands_total{cmd="get",node="m"} 2`,
		`dcache_keys{node="m"} 1`,
		`dcache_keyspace_hits_total{node="m"} 1`,
		`dcache_keyspace_misses_total{node="m"} 1`,
		`dcache_command_duration_seconds_bucket{cmd="set"`,
		`dcache_connected_clients{node="m"}`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("metrics missing %q", want)
		}
	}
	h, err := http.Get("http://" + n.MetricsAddr() + "/healthz")
	if err != nil || h.StatusCode != 200 {
		t.Fatalf("healthz: %v", err)
	}
	h.Body.Close()
}

// A primary that is back before anybody has noticed that it was gone has an
// empty store. Its replicas have everything, and one of them has to take over.
func TestPrimaryRestartedAtOnceDoesNotEmptyItsReplicas(t *testing.T) {
	p, rs := startShard(t)
	for i := range 300 {
		set(t, p, fmt.Sprint("k", i), "v")
	}
	eventually(t, 5*time.Second, "all caught up", func() bool {
		return rs[0].Store.Len() == 300 && rs[1].Store.Len() == 300 && rs[2].Store.Len() == 300
	})
	addr := p.Addr()
	p.Kill()
	c := baseConfig("p")
	c.Addr, c.Cluster, c.Shard, c.Seeds = addr, true, "s", []string{rs[0].Addr()}
	nodes := append([]*Node{start(t, c)}, rs...)
	eventually(t, 15*time.Second, "a replica took over with all keys", func() bool {
		id := nodes[0].Cluster.View().Primaries["s"].ID
		for _, n := range nodes {
			if n.Cluster.View().Primaries["s"].ID != id || n.Store.Len() != 300 {
				return false
			}
		}
		return id != "" && id != "p"
	})
}

// While a shard waits for its replica to take over, nobody else accepts writes
// for its keys: the replica would come back with the value from before.
func TestWriteDuringFailoverIsNotReplacedByOldValue(t *testing.T) {
	ctx := context.Background()
	mk := func(id, shard, role string, seeds ...string) *Node {
		c := baseConfig(id)
		c.Cluster, c.Shard, c.Role, c.Seeds = true, shard, role, seeds
		return start(t, c)
	}
	p1 := mk("p1", "s1", "primary")
	r1 := mk("r1", "s1", "replica", p1.Addr())
	p2 := mk("p2", "s2", "primary", p1.Addr())
	waitConverged(t, []*Node{p1, r1, p2}, 2)
	var keys []string
	for i := range 200 {
		if k := fmt.Sprint("k", i); p2.Cluster.View().Ring.OwnerString(k) == "s1" {
			keys = append(keys, k)
			set(t, p1, k, "old")
		}
	}
	eventually(t, 5*time.Second, "replica in sync", func() bool { return r1.Store.Len() == len(keys) })
	eventually(t, 5*time.Second, "the replica's position is known", func() bool {
		return len(p2.Cluster.View().Alive) == 3 && len(r1.Cluster.View().Alive) == 3
	})
	time.Sleep(500 * time.Millisecond) // some rounds of gossip
	p1.Kill()

	// Write every key as soon as either of the others accepts it.
	conns := []*redis.Client{client(t, p2.Addr()), client(t, r1.Addr())}
	written := map[string]bool{}
	eventually(t, 15*time.Second, "all keys written", func() bool {
		for _, k := range keys {
			for _, c := range conns {
				if !written[k] && c.Set(ctx, k, "new", 0).Err() == nil {
					written[k] = true
				}
			}
		}
		return len(written) == len(keys)
	})
	eventually(t, 10*time.Second, "one owner per key", func() bool {
		return r1.Cluster.View().IsPrimary() && p2.Cluster.View().Primaries["s1"].ID == "r1" && r1.Store.Len() == len(keys) && p2.Store.Len() == 0
	})
	for _, k := range keys {
		if v, _ := r1.Store.Get(k); string(v) != "new" {
			t.Fatalf("%s = %q after its write was confirmed", k, v)
		}
	}
}

// leave shuts a node down as cmd/dcache does, and fails the test if that loses something.
func leave(t *testing.T, n *Node) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := n.Shutdown(ctx); err != nil {
		t.Fatalf("%s: %v", n.Config.NodeID, err)
	}
}

// Everything that was confirmed before the shutdown is on the replica that takes over,
// also what was written in the last instant.
func TestGracefulLeaveKeepsTheLastWrites(t *testing.T) {
	p, rs := startShard(t)
	const keys = 20_000
	value := strings.Repeat("v", 2000)
	for i := range keys {
		set(t, p, fmt.Sprint("k", i), value)
	}
	leave(t, p) // the replicas cannot have all of it yet
	eventually(t, 15*time.Second, "all keys on all replicas", func() bool {
		return rs[0].Store.Len() == keys && rs[1].Store.Len() == keys && rs[2].Store.Len() == keys
	})
}

// Two nodes that are restarted one after the other, as in an update. The second one
// has to wait until the first one has the data.
func TestRollingRestartKeepsTheData(t *testing.T) {
	mk := func(id, role, addr string, seeds ...string) *Node {
		c := baseConfig(id)
		c.Cluster, c.Shard, c.Role, c.Seeds = true, "s", role, seeds
		if addr != "" {
			c.Addr = addr
		}
		return start(t, c)
	}
	c := baseConfig("other") // a seed that stays, in a shard of its own
	c.Cluster = true
	other := start(t, c)
	p := mk("p", "primary", "", other.Addr())
	r := mk("r", "replica", "", other.Addr())
	eventually(t, 10*time.Second, "replica in sync", func() bool { return r.Replication.Stats().LinkUp && len(p.Cluster.View().Alive) == 3 })
	mine := 0
	eventually(t, 10*time.Second, "both shards on the ring", func() bool { return p.Cluster.View().Ring.Len() == 2 })
	for i := range 500 {
		if k := fmt.Sprint("k", i); p.Cluster.View().Ring.OwnerString(k) == "s" {
			set(t, p, k, "v")
			mine++
		}
	}
	// The next node follows when the others know that the one before is back, but not when it has its data again.
	known := func() bool {
		return len(p.Cluster.View().Alive) == 3 && len(r.Cluster.View().Alive) == 3 && len(other.Cluster.View().Alive) == 3
	}
	for range 3 {
		eventually(t, 10*time.Second, "all nodes known", known)
		addr := p.Addr()
		leave(t, p)
		p = mk("p", "primary", addr, other.Addr())
		eventually(t, 10*time.Second, "all nodes known", known)
		addr = r.Addr()
		leave(t, r) // has everything, and p has nothing yet
		r = mk("r", "replica", addr, other.Addr())
	}
	eventually(t, 20*time.Second, "all keys on both nodes", func() bool {
		return p.Store.Len() == mine && r.Store.Len() == mine && other.Store.Len() == 0
	})
}

// A replica that is asked to leave when its primary has just left is the only one with the data.
func TestReplicaWithTheLastCopyHandsItOver(t *testing.T) {
	mk := func(id, shard, role string, seeds ...string) *Node {
		c := baseConfig(id)
		c.Cluster, c.Shard, c.Role, c.Seeds = true, shard, role, seeds
		return start(t, c)
	}
	other := mk("other", "o", "primary")
	p := mk("p", "s", "primary", other.Addr())
	r := mk("r", "s", "replica", other.Addr())
	waitConverged(t, []*Node{other, p, r}, 2)
	eventually(t, 10*time.Second, "replica in sync", func() bool { return r.Replication.Stats().LinkUp })
	for i := range 300 {
		set(t, p, fmt.Sprint("k", i), "v")
	}
	leave(t, p)
	leave(t, r)
	eventually(t, 10*time.Second, "all keys on the last node", func() bool { return other.Store.Len() == 300 })
}

// If everybody leaves, there is nobody to wait for.
func TestShutdownOfTheWholeClusterIsQuick(t *testing.T) {
	p, rs := startShard(t)
	set(t, p, "k", "v")
	begin := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	for _, n := range append(rs, p) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = n.Shutdown(ctx) // the last one cannot hand over anything, and says so
		}()
	}
	wg.Wait()
	if took := time.Since(begin); took > 5*time.Second {
		t.Errorf("took %v", took)
	}
}
