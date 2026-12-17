package config

import (
	"strings"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/store"
)

func env(m map[string]string) getenv { return func(k string) string { return m[k] } }

func TestDefaults(t *testing.T) {
	cfg, err := Load(nil, env(map[string]string{"DCACHE_NODE_ID": "n1"}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Addr != ":6379" || cfg.MaxMemory != 0 || cfg.Policy != store.AllKeysLRU || cfg.Shards != 64 ||
		cfg.Cluster || cfg.VNodes != 160 || cfg.GossipInterval != 500*time.Millisecond || cfg.Shard != "n1" ||
		cfg.ReplBacklog != 1<<20 {
		t.Fatalf("defaults: %+v", cfg)
	}
}

func TestEnvAndFlagsPrecedence(t *testing.T) {
	e := env(map[string]string{
		"DCACHE_NODE_ID":   "env-node",
		"DCACHE_MAXMEMORY": "64mb",
		"DCACHE_CLUSTER":   "true",
		"DCACHE_SEEDS":     "a:1, b:2,,",
		"DCACHE_ADDR":      ":7000",
	})
	cfg, err := Load([]string{"--node-id", "flag-node", "--maxmemory", "1gb", "--role", "replica", "--shard", "s1"}, e)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.NodeID != "flag-node" || cfg.MaxMemory != 1<<30 || !cfg.Cluster || cfg.Role != "replica" || cfg.Shard != "s1" {
		t.Fatalf("%+v", cfg)
	}
	if strings.Join(cfg.Seeds, "|") != "a:1|b:2" {
		t.Fatalf("seeds %q", cfg.Seeds)
	}
	if !strings.HasSuffix(cfg.AdvertiseAddr, ":7000") {
		t.Fatalf("advertise addr %q", cfg.AdvertiseAddr)
	}
}

func TestValidationErrorsAreCollected(t *testing.T) {
	_, err := Load([]string{"--maxmemory", "lots", "--maxmemory-policy", "random", "--shards", "0",
		"--role", "boss", "--gossip-interval", "-1s", "--cluster", "maybe"}, env(map[string]string{"DCACHE_NODE_ID": "n"}))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, want := range []string{"maxmemory", "eviction policy", "shards", "role", "gossip-interval", "cluster"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error does not mention %q: %v", want, err)
		}
	}
}

func TestReplicaOfRejectedInClusterMode(t *testing.T) {
	_, err := Load([]string{"--cluster=true", "--replicaof", "h:1"}, env(map[string]string{"DCACHE_NODE_ID": "n"}))
	if err == nil || !strings.Contains(err.Error(), "replicaof") {
		t.Fatalf("got %v", err)
	}
}

func TestReplBacklogSize(t *testing.T) {
	cfg, err := Load([]string{"--repl-backlog-size", "0"}, env(map[string]string{"DCACHE_NODE_ID": "n", "DCACHE_REPL_BACKLOG_SIZE": "8mb"}))
	if err != nil || cfg.ReplBacklog != 0 {
		t.Fatalf("flag 0 should disable the backlog: %+v, %v", cfg, err)
	}
	cfg, err = Load(nil, env(map[string]string{"DCACHE_NODE_ID": "n", "DCACHE_REPL_BACKLOG_SIZE": "8mb"}))
	if err != nil || cfg.ReplBacklog != 8<<20 {
		t.Fatalf("env 8mb: %+v, %v", cfg, err)
	}
	if _, err := Load([]string{"--repl-backlog-size", "2gb"}, env(map[string]string{"DCACHE_NODE_ID": "n"})); err == nil ||
		!strings.Contains(err.Error(), "repl-backlog-size") {
		t.Fatalf("2gb should be refused: %v", err)
	}
}

func TestParseBytes(t *testing.T) {
	cases := map[string]int64{"0": 0, "100": 100, "1kb": 1024, "2K": 2048, "64mb": 64 << 20, "3GB": 3 << 30, "10b": 10}
	for in, want := range cases {
		got, err := ParseBytes(in)
		if err != nil || got != want {
			t.Errorf("ParseBytes(%q)=%d,%v want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "-1", "abc", "1tb", "99999999999gb"} {
		if _, err := ParseBytes(bad); err == nil {
			t.Errorf("ParseBytes(%q) should fail", bad)
		}
	}
}
