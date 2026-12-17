// Package config loads dcache settings from environment variables
// (DCACHE_*) with command-line flags taking precedence.
package config

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/store"
)

// Config is the full node configuration.
type Config struct {
	Addr          string
	AdvertiseAddr string
	NodeID        string
	MetricsAddr   string
	MaxMemory     int64
	Policy        store.EvictionPolicy
	Shards        int
	MaxClients    int
	LogLevel      string
	LogFormat     string

	ReplicaOf   string // standalone replication: follow this primary
	ReplBacklog int64  // replication backlog bytes for partial resync, 0 = disabled

	Cluster        bool
	Seeds          []string
	Shard          string
	Role           string
	VNodes         int
	GossipInterval time.Duration
	FailTimeout    time.Duration
}

type getenv func(string) string

// Load parses args (without the program name) on top of the environment.
func Load(args []string, env getenv) (*Config, error) {
	if env == nil {
		env = os.Getenv
	}
	str := func(k, def string) string {
		if v := env(k); v != "" {
			return v
		}
		return def
	}
	host, _ := os.Hostname()
	fs := flag.NewFlagSet("dcache", flag.ContinueOnError)
	var (
		cfg         Config
		maxMem      string
		policy      string
		seeds       string
		shards      string
		maxClients  string
		vnodes      string
		gossip      string
		failTimeout string
		cluster     string
		backlog     string
	)
	fs.StringVar(&cfg.Addr, "addr", str("DCACHE_ADDR", ":6379"), "listen address (DCACHE_ADDR)")
	fs.StringVar(&cfg.AdvertiseAddr, "advertise-addr", str("DCACHE_ADVERTISE_ADDR", ""), "address other nodes and clients use to reach this node (DCACHE_ADVERTISE_ADDR; default hostname:port)")
	fs.StringVar(&cfg.NodeID, "node-id", str("DCACHE_NODE_ID", host), "unique node ID (DCACHE_NODE_ID; default hostname)")
	fs.StringVar(&cfg.MetricsAddr, "metrics-addr", str("DCACHE_METRICS_ADDR", ":9121"), "Prometheus /metrics listen address, empty to disable (DCACHE_METRICS_ADDR)")
	fs.StringVar(&maxMem, "maxmemory", str("DCACHE_MAXMEMORY", "0"), "memory limit such as 256mb or 2gb, 0 = unlimited (DCACHE_MAXMEMORY)")
	fs.StringVar(&policy, "maxmemory-policy", str("DCACHE_MAXMEMORY_POLICY", "allkeys-lru"), "allkeys-lru or noeviction (DCACHE_MAXMEMORY_POLICY)")
	fs.StringVar(&shards, "shards", str("DCACHE_SHARDS", "64"), "lock shards in the keyspace (DCACHE_SHARDS)")
	fs.StringVar(&maxClients, "maxclients", str("DCACHE_MAXCLIENTS", "10000"), "maximum client connections (DCACHE_MAXCLIENTS)")
	fs.StringVar(&cfg.LogLevel, "log-level", str("DCACHE_LOG_LEVEL", "info"), "debug, info, warn or error (DCACHE_LOG_LEVEL)")
	fs.StringVar(&cfg.LogFormat, "log-format", str("DCACHE_LOG_FORMAT", "text"), "text or json (DCACHE_LOG_FORMAT)")
	fs.StringVar(&cfg.ReplicaOf, "replicaof", str("DCACHE_REPLICAOF", ""), "standalone mode: replicate from host:port (DCACHE_REPLICAOF)")
	fs.StringVar(&backlog, "repl-backlog-size", str("DCACHE_REPL_BACKLOG_SIZE", "1mb"), "replication backlog that lets a reconnecting replica resync partially, 0 = disabled (DCACHE_REPL_BACKLOG_SIZE)")
	fs.StringVar(&cluster, "cluster", str("DCACHE_CLUSTER", "false"), "enable cluster mode (DCACHE_CLUSTER)")
	fs.StringVar(&seeds, "seeds", str("DCACHE_SEEDS", ""), "comma-separated seed addresses (DCACHE_SEEDS)")
	fs.StringVar(&cfg.Shard, "shard", str("DCACHE_SHARD", ""), "shard this node belongs to; default its node ID (DCACHE_SHARD)")
	fs.StringVar(&cfg.Role, "role", str("DCACHE_ROLE", "primary"), "initial role in the shard: primary or replica (DCACHE_ROLE)")
	fs.StringVar(&vnodes, "vnodes", str("DCACHE_VNODES", "160"), "virtual nodes per shard (DCACHE_VNODES)")
	fs.StringVar(&gossip, "gossip-interval", str("DCACHE_GOSSIP_INTERVAL", "500ms"), "gossip period (DCACHE_GOSSIP_INTERVAL)")
	fs.StringVar(&failTimeout, "fail-timeout", str("DCACHE_FAIL_TIMEOUT", "3s"), "silence before a member is declared dead (DCACHE_FAIL_TIMEOUT)")
	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	var errs []error
	var err error
	if cfg.MaxMemory, err = ParseBytes(maxMem); err != nil {
		errs = append(errs, fmt.Errorf("maxmemory: %w", err))
	}
	if cfg.ReplBacklog, err = ParseBytes(backlog); err != nil {
		errs = append(errs, fmt.Errorf("repl-backlog-size: %w", err))
	} else if cfg.ReplBacklog > 1<<30 {
		errs = append(errs, fmt.Errorf("repl-backlog-size: at most 1gb, got %q", backlog))
	}
	if cfg.Policy, err = store.ParseEvictionPolicy(policy); err != nil {
		errs = append(errs, err)
	}
	intVal := func(name, v string, min int) int {
		n, err := strconv.Atoi(v)
		if err != nil || n < min {
			errs = append(errs, fmt.Errorf("%s: want an integer >= %d, got %q", name, min, v))
		}
		return n
	}
	cfg.Shards = intVal("shards", shards, 1)
	cfg.MaxClients = intVal("maxclients", maxClients, 0)
	cfg.VNodes = intVal("vnodes", vnodes, 1)
	dur := func(name, v string) time.Duration {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			errs = append(errs, fmt.Errorf("%s: want a positive duration, got %q", name, v))
		}
		return d
	}
	cfg.GossipInterval = dur("gossip-interval", gossip)
	cfg.FailTimeout = dur("fail-timeout", failTimeout)
	if cfg.Cluster, err = strconv.ParseBool(cluster); err != nil {
		errs = append(errs, fmt.Errorf("cluster: want true or false, got %q", cluster))
	}
	for _, s := range strings.Split(seeds, ",") {
		if s = strings.TrimSpace(s); s != "" {
			cfg.Seeds = append(cfg.Seeds, s)
		}
	}
	if cfg.Role != "primary" && cfg.Role != "replica" {
		errs = append(errs, fmt.Errorf("role: want primary or replica, got %q", cfg.Role))
	}
	if cfg.NodeID == "" {
		errs = append(errs, errors.New("node-id is required"))
	}
	if cfg.Cluster && cfg.ReplicaOf != "" {
		errs = append(errs, errors.New("replicaof is for standalone mode; in cluster mode use --shard and --role replica"))
	}
	if cfg.Cluster && cfg.AdvertiseAddr == "" {
		_, port, err := net.SplitHostPort(cfg.Addr)
		if err != nil {
			errs = append(errs, fmt.Errorf("addr: %w", err))
		} else {
			cfg.AdvertiseAddr = net.JoinHostPort(host, port)
		}
	}
	if cfg.Shard == "" {
		cfg.Shard = cfg.NodeID
	}
	return &cfg, errors.Join(errs...)
}

// ParseBytes parses sizes like "0", "1048576", "512kb", "64mb", "2gb"
// (binary multiples, as in redis.conf).
func ParseBytes(s string) (int64, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	mult := int64(1)
	for _, u := range []struct {
		suffix string
		m      int64
	}{{"gb", 1 << 30}, {"mb", 1 << 20}, {"kb", 1 << 10}, {"g", 1 << 30}, {"m", 1 << 20}, {"k", 1 << 10}, {"b", 1}} {
		if strings.HasSuffix(s, u.suffix) {
			s, mult = strings.TrimSuffix(s, u.suffix), u.m
			break
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("invalid size %q", s)
	}
	if n > (1<<62)/mult {
		return 0, fmt.Errorf("size %q too large", s)
	}
	return n * mult, nil
}
