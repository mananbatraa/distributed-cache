package loadgen

import (
	"math/bits"
	"time"
)

// subBits sets the histogram's precision: each power-of-two range of
// nanoseconds is split into 2^subBits linear buckets, so a recorded value
// is reported within 1/2^subBits (about 1.6%) of its true value.
const subBits = 6

const (
	subCount   = 1 << subBits
	numBuckets = (64 - subBits + 1) * subCount
)

// Histogram records latencies in log-linear buckets (the HdrHistogram
// layout, fixed precision). The zero value is ready to use. It is not safe
// for concurrent use: give each worker its own and Merge them.
type Histogram struct {
	counts [numBuckets]uint64
	n      uint64
	max    time.Duration
	sum    time.Duration
}

func bucketOf(v uint64) int {
	if v < subCount {
		return int(v)
	}
	exp := bits.Len64(v) - subBits // >= 1
	return exp*subCount + int(v>>uint(exp-1)) - subCount
}

// lowerBound is the smallest value that lands in bucket i.
func lowerBound(i int) uint64 {
	if i < subCount {
		return uint64(i)
	}
	exp := i / subCount
	sub := uint64(i%subCount + subCount)
	return sub << uint(exp-1)
}

// Record adds one latency.
func (h *Histogram) Record(d time.Duration) {
	if d < 0 {
		d = 0
	}
	h.counts[bucketOf(uint64(d))]++
	h.n++
	h.sum += d
	h.max = max(h.max, d)
}

// Merge adds o's samples to h.
func (h *Histogram) Merge(o *Histogram) {
	for i, c := range o.counts {
		h.counts[i] += c
	}
	h.n += o.n
	h.sum += o.sum
	h.max = max(h.max, o.max)
}

// Count is the number of samples.
func (h *Histogram) Count() uint64 { return h.n }

// Max is the largest sample.
func (h *Histogram) Max() time.Duration { return h.max }

// Mean is the average sample.
func (h *Histogram) Mean() time.Duration {
	if h.n == 0 {
		return 0
	}
	return h.sum / time.Duration(h.n)
}

// Quantile returns the value at quantile q (0..1): the lower bound of the
// bucket holding the ceil(q*n)-th smallest sample, capped at Max.
func (h *Histogram) Quantile(q float64) time.Duration {
	if h.n == 0 {
		return 0
	}
	rank := uint64(q * float64(h.n))
	if float64(rank) < q*float64(h.n) {
		rank++
	}
	rank = max(rank, 1)
	var seen uint64
	for i, c := range h.counts {
		seen += c
		if seen >= rank {
			return min(time.Duration(lowerBound(i)), h.max)
		}
	}
	return h.max
}
