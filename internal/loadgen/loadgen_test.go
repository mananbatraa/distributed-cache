package loadgen

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestBucketsRoundTrip(t *testing.T) {
	prev := -1
	for _, v := range []uint64{0, 1, 63, 64, 65, 127, 128, 129, 1000, 1 << 20, 1<<40 + 12345, 1<<63 - 1} {
		i := bucketOf(v)
		if i < prev {
			t.Fatalf("bucketOf not monotonic at %d", v)
		}
		prev = i
		lo := lowerBound(i)
		if lo > v {
			t.Fatalf("lowerBound(bucketOf(%d)) = %d > value", v, lo)
		}
		if v >= subCount && float64(v-lo)/float64(v) > 1.0/subCount {
			t.Fatalf("value %d reported as %d: error above 1/%d", v, lo, subCount)
		}
		if i+1 < numBuckets && lowerBound(i+1) <= v {
			t.Fatalf("value %d belongs to a later bucket", v)
		}
	}
}

func TestQuantilesMatchExactWithinPrecision(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	var h Histogram
	var vals []time.Duration
	for range 50_000 {
		// Log-normal-ish latencies from 10µs to tens of ms.
		d := time.Duration(10_000 * (1 + rng.ExpFloat64()*rng.ExpFloat64()*50))
		vals = append(vals, d)
		h.Record(d)
	}
	slices.Sort(vals)
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999, 1} {
		idx := int(q*float64(len(vals))+0.999999) - 1
		want := vals[max(idx, 0)]
		got := h.Quantile(q)
		if got > want || float64(want-got)/float64(want) > 1.0/subCount {
			t.Errorf("q%.3f = %v, exact %v", q, got, want)
		}
	}
	if h.Max() != vals[len(vals)-1] || h.Count() != uint64(len(vals)) {
		t.Fatalf("max/count = %v/%d", h.Max(), h.Count())
	}
}

func TestMergeEqualsSingleHistogram(t *testing.T) {
	var a, b, all Histogram
	for i := range 1000 {
		d := time.Duration(i*i) * time.Microsecond
		all.Record(d)
		if i%2 == 0 {
			a.Record(d)
		} else {
			b.Record(d)
		}
	}
	a.Merge(&b)
	if a != all {
		t.Fatal("merged histogram differs")
	}
	var empty Histogram
	if empty.Quantile(0.99) != 0 || empty.Mean() != 0 {
		t.Fatal("empty histogram should report zeros")
	}
}

// fake is an in-memory Target.
type fake struct {
	mu    sync.Mutex
	m     map[string][]byte
	gets  map[string]int
	fail  atomic.Int64 // fail every n-th request when > 0
	count atomic.Int64
	delay time.Duration
}

func newFake() *fake { return &fake{m: map[string][]byte{}, gets: map[string]int{}} }

var errBoom = errors.New("boom")

func (f *fake) maybeFail() error {
	n := f.count.Add(1)
	if k := f.fail.Load(); k > 0 && n%k == 0 {
		return errBoom
	}
	if f.delay > 0 {
		time.Sleep(f.delay)
	}
	return nil
}

func (f *fake) Get(_ context.Context, key string) ([]byte, error) {
	if err := f.maybeFail(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.gets[key]++
	v, ok := f.m[key]
	if !ok {
		return nil, ErrMiss
	}
	return v, nil
}

func (f *fake) Set(_ context.Context, key string, val []byte, _ time.Duration) error {
	if err := f.maybeFail(); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.m[key] = slices.Clone(val)
	return nil
}

func TestRunRequestBudgetAndMix(t *testing.T) {
	f := newFake()
	res, err := Run(context.Background(), f, Config{Workers: 8, Requests: 20_000, Keys: 500, ReadRatio: 0.8, ValueSize: 32, Seed: 7})
	if err != nil {
		t.Fatal(err)
	}
	if res.Ops() != 20_000 || res.Errors != 0 {
		t.Fatalf("ops=%d errors=%d", res.Ops(), res.Errors)
	}
	if share := float64(res.Gets) / float64(res.Ops()); share < 0.77 || share > 0.83 {
		t.Fatalf("read share %.3f, want ~0.8", share)
	}
	if res.Hits+res.Misses != res.Gets || res.Latency.Count() != res.Ops() {
		t.Fatal("counters don't add up")
	}
	if res.GetLat.Count() != res.Gets || res.SetLat.Count() != res.Sets {
		t.Fatal("per-op histograms don't match counts")
	}
	if len(f.m) == 0 {
		t.Fatal("no keys written")
	}
	for k, v := range f.m {
		if len(v) != 32 {
			t.Fatalf("%s has %d bytes, want 32", k, len(v))
		}
	}
	if res.Throughput() <= 0 {
		t.Fatal("no throughput")
	}
}

func TestPrefillMakesEveryReadHit(t *testing.T) {
	f := newFake()
	res, err := Run(context.Background(), f, Config{Workers: 4, Requests: 5000, Keys: 1000, ReadRatio: 1, Prefill: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(f.m) != 1000 {
		t.Fatalf("prefill wrote %d keys", len(f.m))
	}
	if res.HitRatio() != 1 || res.Sets != 0 {
		t.Fatalf("hit ratio %.3f, sets %d", res.HitRatio(), res.Sets)
	}
}

func TestZipfSkewsTowardsHotKeys(t *testing.T) {
	f := newFake()
	if _, err := Run(context.Background(), f, Config{Workers: 4, Requests: 40_000, Keys: 10_000, ReadRatio: 1, Zipf: 1.1, Seed: 3}); err != nil {
		t.Fatal(err)
	}
	hot := 0
	for i := range 100 { // hottest 1% of keys
		hot += f.gets[KeyName("bench:", i)]
	}
	if share := float64(hot) / 40_000; share < 0.5 {
		t.Fatalf("top 1%% of keys got %.2f of reads; Zipf should concentrate them", share)
	}

	u := newFake()
	if _, err := Run(context.Background(), u, Config{Workers: 4, Requests: 40_000, Keys: 10_000, ReadRatio: 1, Seed: 3}); err != nil {
		t.Fatal(err)
	}
	hot = 0
	for i := range 100 {
		hot += u.gets[KeyName("bench:", i)]
	}
	if share := float64(hot) / 40_000; share > 0.03 {
		t.Fatalf("uniform: top 1%% of keys got %.2f of reads", share)
	}
}

func TestErrorsAreCountedNotTimed(t *testing.T) {
	f := newFake()
	f.fail.Store(10)
	res, err := Run(context.Background(), f, Config{Workers: 2, Requests: 1000, Keys: 10, ReadRatio: 0.5})
	if err != nil {
		t.Fatal(err)
	}
	if res.Errors != 100 || !errors.Is(res.FirstError, errBoom) {
		t.Fatalf("errors=%d first=%v", res.Errors, res.FirstError)
	}
	if res.Ops() != 900 || res.Latency.Count() != 900 {
		t.Fatalf("ops=%d timed=%d", res.Ops(), res.Latency.Count())
	}
}

func TestDurationBoundsTheRun(t *testing.T) {
	f := newFake()
	f.delay = 100 * time.Microsecond
	start := time.Now()
	res, err := Run(context.Background(), f, Config{Workers: 4, Duration: 150 * time.Millisecond, Keys: 100, ReadRatio: 0.5})
	if err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el > 2*time.Second {
		t.Fatalf("run took %v", el)
	}
	if res.Ops() == 0 || res.Errors != 0 {
		t.Fatalf("ops=%d errors=%d (requests cut by the deadline must not count as errors)", res.Ops(), res.Errors)
	}
}

func TestConfigValidation(t *testing.T) {
	for _, cfg := range []Config{{Requests: 1, ReadRatio: 1.5}, {Keys: 10}} {
		if _, err := Run(context.Background(), newFake(), cfg); err == nil {
			t.Errorf("config %+v accepted", cfg)
		}
	}
}
