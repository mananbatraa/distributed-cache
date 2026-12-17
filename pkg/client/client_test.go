package client_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/config"
	"github.com/mananbatraa/distributed-cache/internal/node"
	"github.com/mananbatraa/distributed-cache/internal/store"
	"github.com/mananbatraa/distributed-cache/pkg/client"
)

func cfg(id, shard, role string, seeds ...string) *config.Config {
	return &config.Config{
		Addr: "127.0.0.1:0", NodeID: id, Shard: shard, Role: role, Cluster: true, Seeds: seeds,
		Shards: 8, VNodes: 32, MaxClients: 1000, Policy: store.AllKeysLRU,
		GossipInterval: 50 * time.Millisecond, FailTimeout: 500 * time.Millisecond,
	}
}

func startNode(t *testing.T, c *config.Config) *node.Node {
	t.Helper()
	n, err := node.Start(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Kill)
	return n
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// cluster starts shards s1..sN, each with a primary and optionally a replica.
func startCluster(t *testing.T, shards int, replicas bool) (primaries, reps []*node.Node) {
	t.Helper()
	var seed string
	for i := 1; i <= shards; i++ {
		var seeds []string
		if seed != "" {
			seeds = []string{seed}
		}
		p := startNode(t, cfg(fmt.Sprint("p", i), fmt.Sprint("s", i), "primary", seeds...))
		if seed == "" {
			seed = p.Addr()
		}
		primaries = append(primaries, p)
		if replicas {
			reps = append(reps, startNode(t, cfg(fmt.Sprint("r", i), fmt.Sprint("s", i), "replica", seed)))
		}
	}
	all := append(append([]*node.Node{}, primaries...), reps...)
	eventually(t, "cluster convergence", func() bool {
		for _, n := range all {
			v := n.Cluster.View()
			if v.Ring.Len() != shards || len(v.Alive) != len(all) {
				return false
			}
		}
		return true
	})
	return primaries, reps
}

func TestRoutesDirectlyWithoutRedirects(t *testing.T) {
	ctx := context.Background()
	ps, _ := startCluster(t, 3, false)
	c, err := client.New(ctx, client.Options{Seeds: []string{ps[0].Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if len(c.Shards()) != 3 {
		t.Fatalf("shards %v", c.Shards())
	}
	for i := range 300 {
		if err := c.Set(ctx, fmt.Sprint("k", i), []byte(fmt.Sprint(i)), 0); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 300 {
		v, err := c.Get(ctx, fmt.Sprint("k", i))
		if err != nil || string(v) != fmt.Sprint(i) {
			t.Fatalf("k%d: %q %v", i, v, err)
		}
	}
	if st := c.Stats(); st.Redirects != 0 {
		t.Fatalf("client-side ring disagrees with the servers: %d redirects", st.Redirects)
	}
	if _, err := c.Get(ctx, "missing"); !errors.Is(err, client.ErrNotFound) {
		t.Fatalf("want ErrNotFound, got %v", err)
	}
}

func TestMultiKeyFanOut(t *testing.T) {
	ctx := context.Background()
	ps, _ := startCluster(t, 3, false)
	c, err := client.New(ctx, client.Options{Seeds: []string{ps[1].Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	pairs := map[string][]byte{}
	var keys []string
	for i := range 100 {
		k := fmt.Sprint("m", i)
		pairs[k] = []byte(fmt.Sprint("v", i))
		keys = append(keys, k)
	}
	if err := c.MSet(ctx, pairs); err != nil {
		t.Fatal(err)
	}
	vals, err := c.MGet(ctx, append(keys, "nope")...)
	if err != nil {
		t.Fatal(err)
	}
	for i, k := range keys {
		if string(vals[i]) != string(pairs[k]) {
			t.Fatalf("%s=%q", k, vals[i])
		}
	}
	if vals[100] != nil {
		t.Fatal("missing key should be nil")
	}
	n, err := c.Del(ctx, append(keys[:50], "nope")...)
	if err != nil || n != 50 {
		t.Fatalf("del %d %v", n, err)
	}
	// Counters and TTLs.
	if v, _ := c.IncrBy(ctx, "ctr", 5); v != 5 {
		t.Fatal("incrby")
	}
	if ok, _ := c.SetNX(ctx, "ctr", []byte("x"), 0); ok {
		t.Fatal("setnx on existing")
	}
	if ok, _ := c.Expire(ctx, "ctr", time.Minute); !ok {
		t.Fatal("expire")
	}
	if d, _ := c.TTL(ctx, "ctr"); d <= 0 || d > time.Minute {
		t.Fatalf("ttl %v", d)
	}
	if v, err := c.Do(ctx, "ctr", false, "STRLEN", "ctr"); err != nil || v.(int64) != 1 {
		t.Fatalf("do: %v %v", v, err)
	}
}

func TestSurvivesFailoverAndTopologyChanges(t *testing.T) {
	ctx := context.Background()
	ps, reps := startCluster(t, 2, true)
	c, err := client.New(ctx, client.Options{Seeds: []string{ps[1].Addr()}, RefreshInterval: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := range 200 {
		if err := c.Set(ctx, fmt.Sprint("f", i), []byte("v"), 0); err != nil {
			t.Fatal(err)
		}
	}
	eventually(t, "replica sync", func() bool {
		return reps[0].Replication.Stats().LinkUp && reps[0].Store.Len() == ps[0].Store.Len()
	})
	ps[0].Kill()
	eventually(t, "promotion", func() bool { return reps[0].Cluster.View().IsPrimary() })
	// The client recovers on its own: errors trigger a refresh and retry.
	eventually(t, "client recovers", func() bool {
		for i := range 200 {
			if _, err := c.Get(ctx, fmt.Sprint("f", i)); err != nil {
				return false
			}
		}
		return true
	})
	if c.Stats().Refreshes < 2 {
		t.Fatal("expected topology refreshes")
	}
}

func TestReadFromReplicas(t *testing.T) {
	ctx := context.Background()
	ps, reps := startCluster(t, 2, true)
	w, err := client.New(ctx, client.Options{Seeds: []string{ps[0].Addr()}})
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	for i := range 100 {
		_ = w.Set(ctx, fmt.Sprint("r", i), []byte("v"), 0)
	}
	eventually(t, "replicas in sync", func() bool {
		return reps[0].Store.Len() == ps[0].Store.Len() && reps[1].Store.Len() == ps[1].Store.Len()
	})
	r, err := client.New(ctx, client.Options{Seeds: []string{ps[0].Addr()}, ReadFromReplicas: true})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	before := reps[0].Store.Stats().Hits + reps[1].Store.Stats().Hits
	for i := range 100 {
		if _, err := r.Get(ctx, fmt.Sprint("r", i)); err != nil {
			t.Fatal(err)
		}
	}
	after := reps[0].Store.Stats().Hits + reps[1].Store.Stats().Hits
	if after-before != 100 {
		t.Fatalf("replicas served %d of 100 reads", after-before)
	}
	if r.Stats().Redirects != 0 {
		t.Fatal("replica reads were redirected")
	}
	// Writes still go to primaries.
	if err := r.Set(ctx, "w", []byte("x"), 0); err != nil {
		t.Fatal(err)
	}
}

func TestNewFailsWithoutSeeds(t *testing.T) {
	if _, err := client.New(context.Background(), client.Options{}); err == nil {
		t.Fatal("expected error")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := client.New(ctx, client.Options{Seeds: []string{"127.0.0.1:1"}}); err == nil {
		t.Fatal("expected error for unreachable seed")
	}
}
