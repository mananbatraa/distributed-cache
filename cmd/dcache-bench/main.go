// Command dcache-bench is a load generator for a dcache cluster. It talks to
// the cluster through the Go SDK (client-side routing, no MOVED hops), with
// a configurable read/write mix over a uniform or Zipf-skewed keyspace, and
// prints throughput, hit ratio and latency percentiles.
//
//	dcache-bench -seeds localhost:7001 -duration 30s -clients 64 -read 0.9 -zipf 1.1
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/loadgen"
	"github.com/mananbatraa/distributed-cache/pkg/client"
	"github.com/redis/go-redis/v9"
)

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "dcache-bench:", err)
		os.Exit(1)
	}
}

type quietLogger struct{}

func (quietLogger) Printf(context.Context, string, ...any) {}

// sdkTarget adapts the SDK to loadgen.Target.
type sdkTarget struct{ c *client.Client }

func (t sdkTarget) Get(ctx context.Context, key string) ([]byte, error) {
	v, err := t.c.Get(ctx, key)
	if errors.Is(err, client.ErrNotFound) {
		return nil, loadgen.ErrMiss
	}
	return v, err
}

func (t sdkTarget) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	return t.c.Set(ctx, key, val, ttl)
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("dcache-bench", flag.ContinueOnError)
	seeds := fs.String("seeds", "localhost:6379", "comma-separated node addresses")
	var cfg loadgen.Config
	fs.IntVar(&cfg.Workers, "clients", 50, "concurrent clients")
	fs.DurationVar(&cfg.Duration, "duration", 10*time.Second, "run length (0 = until -requests)")
	fs.Int64Var(&cfg.Requests, "requests", 0, "stop after this many requests (0 = no limit)")
	fs.IntVar(&cfg.Keys, "keys", 100_000, "keyspace size")
	fs.Float64Var(&cfg.Zipf, "zipf", 0, "Zipf exponent (> 1) for skewed keys; 0 = uniform")
	fs.Float64Var(&cfg.ReadRatio, "read", 0.9, "fraction of requests that are GETs")
	fs.IntVar(&cfg.ValueSize, "value-size", 64, "value size in bytes")
	fs.DurationVar(&cfg.TTL, "ttl", 0, "TTL on SETs (0 = none)")
	fs.BoolVar(&cfg.Prefill, "prefill", true, "write every key once before measuring")
	fs.StringVar(&cfg.KeyPrefix, "prefix", "bench:", "key prefix")
	replicas := fs.Bool("replica-reads", false, "send GETs to replicas")
	asJSON := fs.Bool("json", false, "print the result as JSON")
	label := fs.String("label", "", "label for the result row")
	if err := fs.Parse(args); err != nil {
		return err
	}

	if cfg.ReadRatio < 0 || cfg.ReadRatio > 1 {
		return fmt.Errorf("-read %v is outside 0..1", cfg.ReadRatio)
	}
	// Connection errors are counted and reported in the summary; go-redis
	// would also log each one.
	redis.SetLogger(quietLogger{})

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	c, err := client.New(ctx, client.Options{
		Seeds:            strings.Split(*seeds, ","),
		ReadFromReplicas: *replicas,
		PoolSize:         cfg.Workers,
	})
	if err != nil {
		return err
	}
	defer c.Close()

	res, err := loadgen.Run(ctx, sdkTarget{c}, cfg)
	if err != nil {
		return err
	}
	if *asJSON {
		return json.NewEncoder(out).Encode(summary(*label, len(c.Shards()), cfg, res))
	}
	printText(out, *label, len(c.Shards()), cfg, res)
	if res.Errors > 0 {
		return fmt.Errorf("%d requests failed, first: %w", res.Errors, res.FirstError)
	}
	return nil
}

// Summary is the -json output.
type Summary struct {
	Label     string  `json:"label,omitempty"`
	Shards    int     `json:"shards"`
	Clients   int     `json:"clients"`
	ReadRatio float64 `json:"read_ratio"`
	Zipf      float64 `json:"zipf"`
	Ops       uint64  `json:"ops"`
	Errors    uint64  `json:"errors"`
	OpsPerSec float64 `json:"ops_per_sec"`
	HitRatio  float64 `json:"hit_ratio"`
	P50us     float64 `json:"p50_us"`
	P99us     float64 `json:"p99_us"`
	P999us    float64 `json:"p999_us"`
	MaxUs     float64 `json:"max_us"`
}

func us(d time.Duration) float64 { return float64(d) / float64(time.Microsecond) }

func summary(label string, shards int, cfg loadgen.Config, r *loadgen.Result) Summary {
	return Summary{
		Label: label, Shards: shards, Clients: cfg.Workers, ReadRatio: cfg.ReadRatio, Zipf: cfg.Zipf,
		Ops: r.Ops(), Errors: r.Errors, OpsPerSec: r.Throughput(), HitRatio: r.HitRatio(),
		P50us: us(r.Latency.Quantile(0.5)), P99us: us(r.Latency.Quantile(0.99)),
		P999us: us(r.Latency.Quantile(0.999)), MaxUs: us(r.Latency.Max()),
	}
}

func printText(w io.Writer, label string, shards int, cfg loadgen.Config, r *loadgen.Result) {
	if label != "" {
		fmt.Fprintf(w, "%s\n", label)
	}
	fmt.Fprintf(w, "shards=%d clients=%d read=%.2f zipf=%.2f keys=%d value=%dB\n",
		shards, cfg.Workers, cfg.ReadRatio, cfg.Zipf, cfg.Keys, cfg.ValueSize)
	fmt.Fprintf(w, "%d ops in %v: %.0f ops/s, %d errors, hit ratio %.3f\n",
		r.Ops(), r.Elapsed.Round(time.Millisecond), r.Throughput(), r.Errors, r.HitRatio())
	row := func(name string, h *loadgen.Histogram) {
		fmt.Fprintf(w, "%-4s p50 %8.1fµs  p99 %8.1fµs  p99.9 %8.1fµs  max %8.1fµs\n", name,
			us(h.Quantile(0.5)), us(h.Quantile(0.99)), us(h.Quantile(0.999)), us(h.Max()))
	}
	row("all", &r.Latency)
	row("GET", &r.GetLat)
	row("SET", &r.SetLat)
}
