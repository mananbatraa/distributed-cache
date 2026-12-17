// Package loadgen drives a cache with a configurable read/write mix over a
// uniform or Zipf-skewed keyspace and reports throughput and latency
// percentiles. cmd/dcache-bench runs it against a dcache cluster through
// the Go SDK; tests run it against an in-memory fake.
package loadgen

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

// ErrMiss is what a Target returns from Get for a missing key.
var ErrMiss = errors.New("loadgen: miss")

// Target is the cache under test.
type Target interface {
	Get(ctx context.Context, key string) ([]byte, error)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
}

// Config describes a run. Duration or Requests bounds it (whichever ends
// first when both are set).
type Config struct {
	Workers   int           // concurrent clients (default 50)
	Duration  time.Duration // run length
	Requests  int64         // total requests
	Keys      int           // keyspace size (default 100000)
	Zipf      float64       // Zipf exponent s > 1 for skewed keys; <= 1 means uniform
	ReadRatio float64       // fraction of requests that are GETs (0..1)
	ValueSize int           // bytes per value (default 64)
	TTL       time.Duration // TTL on SETs; 0 = none
	Prefill   bool          // SET every key once before measuring
	KeyPrefix string        // default "bench:"
	Seed      uint64        // RNG seed (0 = random)
}

func (c *Config) defaults() error {
	if c.Workers <= 0 {
		c.Workers = 50
	}
	if c.Keys <= 0 {
		c.Keys = 100_000
	}
	if c.ValueSize <= 0 {
		c.ValueSize = 64
	}
	if c.KeyPrefix == "" {
		c.KeyPrefix = "bench:"
	}
	if c.ReadRatio < 0 || c.ReadRatio > 1 {
		return fmt.Errorf("read ratio %v is outside 0..1", c.ReadRatio)
	}
	if c.Duration <= 0 && c.Requests <= 0 {
		return errors.New("set a duration or a request count")
	}
	if c.Seed == 0 {
		c.Seed = rand.Uint64()
	}
	return nil
}

// Result summarises a run.
type Result struct {
	Elapsed        time.Duration
	Gets, Sets     uint64
	Hits, Misses   uint64
	Errors         uint64
	FirstError     error
	Latency        Histogram // every successful request
	GetLat, SetLat Histogram
}

// Ops is the number of successful requests.
func (r *Result) Ops() uint64 { return r.Gets + r.Sets }

// Throughput is successful requests per second.
func (r *Result) Throughput() float64 {
	if r.Elapsed <= 0 {
		return 0
	}
	return float64(r.Ops()) / r.Elapsed.Seconds()
}

// HitRatio is hits / GETs.
func (r *Result) HitRatio() float64 {
	if r.Gets == 0 {
		return 0
	}
	return float64(r.Hits) / float64(r.Gets)
}

// KeyName is the key for index i.
func KeyName(prefix string, i int) string {
	return prefix + strconv.Itoa(i)
}

// Prefill writes every key once using cfg.Workers clients.
func Prefill(ctx context.Context, t Target, cfg Config) error {
	if err := cfg.defaults(); err != nil {
		return err
	}
	val := make([]byte, cfg.ValueSize)
	var next atomic.Int64
	var wg sync.WaitGroup
	errs := make(chan error, cfg.Workers)
	for range cfg.Workers {
		wg.Go(func() {
			for {
				i := int(next.Add(1) - 1)
				if i >= cfg.Keys || ctx.Err() != nil {
					return
				}
				if err := t.Set(ctx, KeyName(cfg.KeyPrefix, i), val, cfg.TTL); err != nil {
					errs <- fmt.Errorf("prefill %d: %w", i, err)
					return
				}
			}
		})
	}
	wg.Wait()
	close(errs)
	return <-errs
}

// Run drives t as cfg describes.
func Run(ctx context.Context, t Target, cfg Config) (*Result, error) {
	if err := cfg.defaults(); err != nil {
		return nil, err
	}
	if cfg.Prefill {
		if err := Prefill(ctx, t, cfg); err != nil {
			return nil, err
		}
	}
	if cfg.Duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, cfg.Duration)
		defer cancel()
	}
	var budget atomic.Int64
	budget.Store(cfg.Requests)
	take := func() bool {
		if cfg.Requests <= 0 {
			return true
		}
		return budget.Add(-1) >= 0
	}

	results := make([]Result, cfg.Workers)
	var wg sync.WaitGroup
	start := time.Now()
	for w := range cfg.Workers {
		wg.Go(func() {
			worker(ctx, t, &cfg, uint64(w), take, &results[w])
		})
	}
	wg.Wait()
	total := &Result{Elapsed: time.Since(start)}
	for i := range results {
		r := &results[i]
		total.Gets += r.Gets
		total.Sets += r.Sets
		total.Hits += r.Hits
		total.Misses += r.Misses
		total.Errors += r.Errors
		if total.FirstError == nil {
			total.FirstError = r.FirstError
		}
		total.Latency.Merge(&r.Latency)
		total.GetLat.Merge(&r.GetLat)
		total.SetLat.Merge(&r.SetLat)
	}
	return total, nil
}

func worker(ctx context.Context, t Target, cfg *Config, id uint64, take func() bool, r *Result) {
	rng := rand.New(rand.NewPCG(cfg.Seed, id))
	pick := keyPicker(rng, cfg)
	val := make([]byte, cfg.ValueSize)
	for i := range val {
		val[i] = 'a' + byte(i%26)
	}
	for ctx.Err() == nil && take() {
		key := KeyName(cfg.KeyPrefix, pick())
		read := rng.Float64() < cfg.ReadRatio
		begin := time.Now()
		var err error
		if read {
			_, err = t.Get(ctx, key)
		} else {
			err = t.Set(ctx, key, val, cfg.TTL)
		}
		lat := time.Since(begin)
		switch {
		case err == nil || errors.Is(err, ErrMiss):
		case ctx.Err() != nil:
			return // the run ended mid-request; not a failure
		default:
			r.Errors++
			if r.FirstError == nil {
				r.FirstError = err
			}
			continue
		}
		r.Latency.Record(lat)
		if read {
			r.Gets++
			r.GetLat.Record(lat)
			if err == nil {
				r.Hits++
			} else {
				r.Misses++
			}
		} else {
			r.Sets++
			r.SetLat.Record(lat)
		}
	}
}

// keyPicker returns a function choosing key indexes in [0, Keys).
func keyPicker(rng *rand.Rand, cfg *Config) func() int {
	if cfg.Zipf > 1 {
		z := rand.NewZipf(rng, cfg.Zipf, 1, uint64(cfg.Keys-1))
		return func() int { return int(z.Uint64()) }
	}
	return func() int { return rng.IntN(cfg.Keys) }
}
