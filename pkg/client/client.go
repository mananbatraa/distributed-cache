// Package client is the Go SDK for dcache clusters.
//
// It fetches the cluster topology (DCACHE.TOPOLOGY) from any node, builds
// the same consistent-hash ring the servers use, and sends each command
// straight to the primary that owns its key, so requests normally take a
// single hop. Multi-key operations (MGet, MSet, Del) are split by owner and
// run in parallel. When the topology changes the client learns it from a
// MOVED reply or a connection error, refreshes, and retries once; it also
// refreshes periodically in the background.
//
// Reads can optionally be served by replicas (ReadFromReplicas), which
// trades read-your-writes consistency for read throughput, like Redis
// Cluster's READONLY mode.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mananbatraa/distributed-cache/internal/cluster"
	"github.com/mananbatraa/distributed-cache/internal/ring"
)

// ErrNotFound is returned by Get for a missing key.
var ErrNotFound = errors.New("dcache: key not found")

// ErrNotReplicated is returned by SetSync when too few replicas confirmed the
// write in time. The primary has stored it, and replicas may still receive it.
var ErrNotReplicated = errors.New("dcache: write not confirmed by enough replicas")

// Options configures a Client.
type Options struct {
	// Seeds are node addresses used to discover the topology.
	Seeds []string
	// ReadFromReplicas sends reads to a random replica of the owning shard
	// when it has one.
	ReadFromReplicas bool
	// RefreshInterval is the background topology refresh period
	// (default 30s; negative disables).
	RefreshInterval time.Duration
	// PoolSize is the connection pool size per node (go-redis default if 0).
	PoolSize int
	// MaxRetries bounds how often one call is retried after a MOVED
	// redirect or a transient failure (default 4; negative means never).
	MaxRetries int
	// DialTimeout, ReadTimeout and WriteTimeout apply to every node.
	DialTimeout, ReadTimeout, WriteTimeout time.Duration
}

type topology struct {
	ring      *ring.Ring
	primaries map[string]cluster.Member
	replicas  map[string][]cluster.Member
}

// Client is safe for concurrent use.
type Client struct {
	opts  Options
	topo  atomic.Pointer[topology]
	mu    sync.Mutex
	nodes map[string]*redis.Client // "addr" or "addr|ro"

	refreshMu sync.Mutex
	lastFetch time.Time
	redirects atomic.Uint64
	retries   atomic.Uint64
	refreshes atomic.Uint64
	stop      chan struct{}
	done      chan struct{}
}

// New connects to the cluster and loads its topology.
func New(ctx context.Context, opts Options) (*Client, error) {
	if len(opts.Seeds) == 0 {
		return nil, errors.New("dcache: at least one seed address is required")
	}
	switch {
	case opts.MaxRetries == 0:
		opts.MaxRetries = 4
	case opts.MaxRetries < 0:
		opts.MaxRetries = 0
	}
	if opts.RefreshInterval == 0 {
		opts.RefreshInterval = 30 * time.Second
	}
	c := &Client{opts: opts, nodes: map[string]*redis.Client{}, stop: make(chan struct{}), done: make(chan struct{})}
	if err := c.Refresh(ctx); err != nil {
		c.closeNodes()
		return nil, err
	}
	go c.refreshLoop()
	return c, nil
}

func (c *Client) refreshLoop() {
	defer close(c.done)
	if c.opts.RefreshInterval < 0 {
		<-c.stop
		return
	}
	t := time.NewTicker(c.opts.RefreshInterval)
	defer t.Stop()
	for {
		select {
		case <-c.stop:
			return
		case <-t.C:
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_ = c.Refresh(ctx)
			cancel()
		}
	}
}

// Close releases all connections.
func (c *Client) Close() error {
	close(c.stop)
	<-c.done
	c.closeNodes()
	return nil
}

func (c *Client) closeNodes() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for k, n := range c.nodes {
		_ = n.Close()
		delete(c.nodes, k)
	}
}

func (c *Client) node(addr string, readonly bool) *redis.Client {
	key := addr
	if readonly {
		key += "|ro"
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if n := c.nodes[key]; n != nil {
		return n
	}
	o := &redis.Options{
		Addr: addr, PoolSize: c.opts.PoolSize, MaxRetries: -1,
		DialTimeout: c.opts.DialTimeout, ReadTimeout: c.opts.ReadTimeout, WriteTimeout: c.opts.WriteTimeout,
	}
	if readonly {
		o.OnConnect = func(ctx context.Context, cn *redis.Conn) error {
			return cn.ReadOnly(ctx).Err()
		}
	}
	n := redis.NewClient(o)
	c.nodes[key] = n
	return n
}

// Refresh reloads the topology from the known nodes (seeds first). Calls
// that arrive while a refresh is running wait for it instead of starting
// another, and refreshes within 100ms of the last one are skipped.
func (c *Client) Refresh(ctx context.Context) error {
	c.refreshMu.Lock()
	defer c.refreshMu.Unlock()
	if time.Since(c.lastFetch) < 100*time.Millisecond && c.topo.Load() != nil {
		return nil
	}
	candidates := append([]string(nil), c.opts.Seeds...)
	if t := c.topo.Load(); t != nil {
		for _, p := range t.primaries {
			candidates = append(candidates, p.Addr)
		}
	}
	rand.Shuffle(len(candidates), func(i, j int) { candidates[i], candidates[j] = candidates[j], candidates[i] })
	var errs []error
	for _, addr := range candidates {
		raw, err := c.node(addr, false).Do(ctx, "DCACHE.TOPOLOGY").Text()
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", addr, err))
			continue
		}
		var t cluster.Topology
		if err := json.Unmarshal([]byte(raw), &t); err != nil {
			errs = append(errs, fmt.Errorf("%s: bad topology: %w", addr, err))
			continue
		}
		if len(t.Primaries) == 0 {
			errs = append(errs, fmt.Errorf("%s: cluster has no primaries yet", addr))
			continue
		}
		shards := make([]string, 0, len(t.Primaries))
		for s := range t.Primaries {
			shards = append(shards, s)
		}
		c.topo.Store(&topology{ring: ring.New(t.VNodes, shards...), primaries: t.Primaries, replicas: t.Replicas})
		c.lastFetch = time.Now()
		c.refreshes.Add(1)
		return nil
	}
	return fmt.Errorf("dcache: topology refresh failed: %w", errors.Join(errs...))
}

// Shards returns the shard names currently on the ring.
func (c *Client) Shards() []string { return c.topo.Load().ring.Nodes() }

// Stats reports routing counters.
type Stats struct {
	Redirects uint64 // MOVED replies followed
	Retries   uint64 // calls repeated after a redirect or transient failure
	Refreshes uint64 // successful topology loads
}

// Stats returns routing counters.
func (c *Client) Stats() Stats {
	return Stats{Redirects: c.redirects.Load(), Retries: c.retries.Load(), Refreshes: c.refreshes.Load()}
}

// route picks the node for key.
func (c *Client) route(key string, write bool) (*redis.Client, error) {
	t := c.topo.Load()
	shard := t.ring.OwnerString(key)
	p, ok := t.primaries[shard]
	if !ok {
		return nil, errors.New("dcache: no primary for key")
	}
	if !write && c.opts.ReadFromReplicas {
		if reps := t.replicas[shard]; len(reps) > 0 {
			return c.node(reps[rand.IntN(len(reps))].Addr, true), nil
		}
	}
	return c.node(p.Addr, false), nil
}

// isRetryable reports whether err means "the topology changed": a MOVED
// redirect, a cluster without an owner, or a network failure.
func isRetryable(err error) (movedTo string, retry bool) {
	if err == nil || errors.Is(err, redis.Nil) {
		return "", false
	}
	msg := err.Error()
	if strings.HasPrefix(msg, "MOVED ") {
		if f := strings.Fields(msg); len(f) == 3 {
			return f[2], true
		}
		return "", true
	}
	if strings.HasPrefix(msg, "CLUSTERDOWN") || strings.HasPrefix(msg, "READONLY") || strings.HasPrefix(msg, "UNBLOCKED") {
		return "", true
	}
	if errors.Is(err, ErrNotReplicated) {
		return "", false
	}
	var re redis.Error
	if errors.As(err, &re) {
		return "", false // any other server error is final
	}
	return "", true // I/O error
}

// do runs cmd against the owner of key. While a failover or rebalance is
// in flight ownership can move more than once, so MOVED redirects are
// followed and transient failures (I/O errors, CLUSTERDOWN, READONLY) are
// retried against a refreshed topology with a short backoff, up to
// MaxRetries times.
func (c *Client) do(ctx context.Context, key string, write bool, cmd func(*redis.Client) error) error {
	var (
		lastErr error
		target  string // address from the last MOVED, tried before the ring
	)
	for attempt := 0; attempt <= c.opts.MaxRetries; attempt++ {
		var n *redis.Client
		if target != "" {
			n = c.node(target, false)
		} else {
			var err error
			if n, err = c.route(key, write); err != nil {
				if lastErr != nil {
					return lastErr
				}
				return err
			}
		}
		err := cmd(n)
		movedTo, retry := isRetryable(err)
		if !retry {
			return err
		}
		lastErr = err
		if attempt == c.opts.MaxRetries {
			break
		}
		if movedTo != "" {
			// Follow the redirect at once, even if the refreshed topology
			// still lags behind it.
			c.redirects.Add(1)
			target = movedTo
		} else {
			target = ""
			if err := sleepCtx(ctx, backoff(attempt)); err != nil {
				return lastErr
			}
		}
		c.retries.Add(1)
		_ = c.Refresh(ctx)
	}
	return lastErr
}

// backoff is the wait before retry attempt+1: 10ms doubling, capped at 200ms.
func backoff(attempt int) time.Duration {
	return min(10*time.Millisecond<<attempt, 200*time.Millisecond)
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// Get returns the value of key or ErrNotFound.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	var out []byte
	err := c.do(ctx, key, false, func(n *redis.Client) error {
		v, err := n.Get(ctx, key).Bytes()
		out = v
		return err
	})
	if errors.Is(err, redis.Nil) {
		return nil, ErrNotFound
	}
	return out, err
}

// Set stores value under key; ttl 0 means no expiry.
func (c *Client) Set(ctx context.Context, key string, value []byte, ttl time.Duration) error {
	return c.do(ctx, key, true, func(n *redis.Client) error {
		return n.Set(ctx, key, value, ttl).Err()
	})
}

// defaultTimeout is go-redis' read and write timeout.
const defaultTimeout = 3 * time.Second

// SetSync is Set, but returns only once replicas of the shard have confirmed that
// they have the value, so that it survives the loss of the primary. If fewer than
// the given number did within timeout, the error is ErrNotReplicated. If the primary
// was replaced while waiting, the value is written again to the new one.
func (c *Client) SetSync(ctx context.Context, key string, value []byte, ttl time.Duration, replicas int, timeout time.Duration) error {
	if replicas < 1 {
		return errors.New("dcache: SetSync needs at least one replica")
	}
	if timeout < time.Millisecond {
		return errors.New("dcache: SetSync needs a timeout of at least 1ms")
	}
	io := c.opts.ReadTimeout
	if io == 0 {
		io = defaultTimeout
	}
	if io > 0 { // negative means none
		io += timeout
	}
	return c.do(ctx, key, true, func(n *redis.Client) error {
		// WAIT is about the writes of its own connection, which a pipeline shares.
		var set *redis.StatusCmd
		var wait *redis.Cmd
		_, err := n.WithTimeout(io).Pipelined(ctx, func(p redis.Pipeliner) error {
			set = p.Set(ctx, key, value, ttl)
			wait = p.Do(ctx, "WAIT", replicas, timeout.Milliseconds())
			return nil
		})
		if set.Err() != nil {
			return set.Err()
		}
		if err != nil {
			return err
		}
		acked, err := wait.Int()
		if err != nil {
			return err
		}
		if acked < replicas {
			return notReplicatedError{acked: acked, want: replicas}
		}
		return nil
	})
}

type notReplicatedError struct{ acked, want int }

func (e notReplicatedError) Error() string {
	return fmt.Sprintf("%v: %d of %d", ErrNotReplicated, e.acked, e.want)
}

func (e notReplicatedError) Unwrap() error { return ErrNotReplicated }

// SetNX stores value only if key does not exist and reports whether it did.
func (c *Client) SetNX(ctx context.Context, key string, value []byte, ttl time.Duration) (bool, error) {
	var ok bool
	err := c.do(ctx, key, true, func(n *redis.Client) error {
		err := n.SetArgs(ctx, key, value, redis.SetArgs{Mode: "NX", TTL: ttl}).Err()
		if errors.Is(err, redis.Nil) {
			ok = false
			return nil
		}
		ok = err == nil
		return err
	})
	return ok, err
}

// IncrBy atomically adds delta to the integer at key.
func (c *Client) IncrBy(ctx context.Context, key string, delta int64) (int64, error) {
	var v int64
	err := c.do(ctx, key, true, func(n *redis.Client) error {
		var err error
		v, err = n.IncrBy(ctx, key, delta).Result()
		return err
	})
	return v, err
}

// Expire sets a TTL and reports whether the key existed.
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) (bool, error) {
	var ok bool
	err := c.do(ctx, key, true, func(n *redis.Client) error {
		var err error
		ok, err = n.PExpire(ctx, key, ttl).Result()
		return err
	})
	return ok, err
}

// TTL returns the remaining time to live; -1 means no TTL, -2 no key
// (as durations of -1ns and -2ns, matching go-redis).
func (c *Client) TTL(ctx context.Context, key string) (time.Duration, error) {
	var d time.Duration
	err := c.do(ctx, key, false, func(n *redis.Client) error {
		var err error
		d, err = n.PTTL(ctx, key).Result()
		return err
	})
	return d, err
}

// groupByShard splits keys (by index) by owning shard.
func (c *Client) groupByShard(keys []string) map[string][]int {
	t := c.topo.Load()
	groups := map[string][]int{}
	for i, k := range keys {
		s := t.ring.OwnerString(k)
		groups[s] = append(groups[s], i)
	}
	return groups
}

// fanOut runs f once per shard group in parallel.
func (c *Client) fanOut(keys []string, f func(idx []int) error) error {
	groups := c.groupByShard(keys)
	var wg sync.WaitGroup
	errs := make(chan error, len(groups))
	for _, idx := range groups {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := f(idx); err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	var all []error
	for e := range errs {
		all = append(all, e)
	}
	return errors.Join(all...)
}

// MGet returns the values of keys in order; missing keys are nil.
func (c *Client) MGet(ctx context.Context, keys ...string) ([][]byte, error) {
	out := make([][]byte, len(keys))
	err := c.fanOut(keys, func(idx []int) error {
		sub := make([]string, len(idx))
		for i, j := range idx {
			sub[i] = keys[j]
		}
		// One pipeline of GETs per shard: a single round trip per node, and
		// no hash-tag requirement as an MGET across slots would have.
		return c.do(ctx, sub[0], false, func(n *redis.Client) error {
			cmds, err := n.Pipelined(ctx, func(p redis.Pipeliner) error {
				for _, k := range sub {
					p.Get(ctx, k)
				}
				return nil
			})
			if err != nil && !errors.Is(err, redis.Nil) {
				return err
			}
			for i, cmd := range cmds {
				if b, err := cmd.(*redis.StringCmd).Bytes(); err == nil {
					out[idx[i]] = b
				}
			}
			return nil
		})
	})
	return out, err
}

// MSet stores all pairs (no TTL), grouped by owner.
func (c *Client) MSet(ctx context.Context, pairs map[string][]byte) error {
	keys := make([]string, 0, len(pairs))
	for k := range pairs {
		keys = append(keys, k)
	}
	return c.fanOut(keys, func(idx []int) error {
		return c.do(ctx, keys[idx[0]], true, func(n *redis.Client) error {
			_, err := n.Pipelined(ctx, func(p redis.Pipeliner) error {
				for _, j := range idx {
					p.Set(ctx, keys[j], pairs[keys[j]], 0)
				}
				return nil
			})
			return err
		})
	})
}

// Del deletes keys and returns how many existed.
func (c *Client) Del(ctx context.Context, keys ...string) (int64, error) {
	var total atomic.Int64
	err := c.fanOut(keys, func(idx []int) error {
		return c.do(ctx, keys[idx[0]], true, func(n *redis.Client) error {
			cmds, err := n.Pipelined(ctx, func(p redis.Pipeliner) error {
				for _, j := range idx {
					p.Del(ctx, keys[j])
				}
				return nil
			})
			if err != nil {
				return err
			}
			for _, cmd := range cmds {
				total.Add(cmd.(*redis.IntCmd).Val())
			}
			return nil
		})
	})
	return total.Load(), err
}

// Do runs an arbitrary single-key command on the owner of key; write
// selects primary routing. args include the command name.
func (c *Client) Do(ctx context.Context, key string, write bool, args ...any) (any, error) {
	var out any
	err := c.do(ctx, key, write, func(n *redis.Client) error {
		var err error
		out, err = n.Do(ctx, args...).Result()
		return err
	})
	return out, err
}
