// Package clock provides a cached millisecond wall clock.
//
// Reading the time costs a vDSO call (and a real syscall on some
// virtualised hosts); the store reads it on every command to check TTLs and
// stamp LRU access times. Like Redis, which caches mstime() per event loop
// iteration, the store only needs millisecond resolution, so a background
// goroutine refreshes an atomic once per resolution tick and readers pay for
// a single atomic load.
package clock

import (
	"context"
	"sync/atomic"
	"time"
)

// DefaultResolution is how often a Coarse clock is refreshed.
const DefaultResolution = time.Millisecond

// Coarse is a wall clock in Unix milliseconds that is refreshed in the
// background. Its zero value is not usable; call NewCoarse.
type Coarse struct {
	ms      atomic.Int64
	running atomic.Bool
	res     time.Duration
}

// NewCoarse returns a clock that reads the real time until Run starts
// refreshing it, so it is correct before (and after) Run.
func NewCoarse(resolution time.Duration) *Coarse {
	if resolution <= 0 {
		resolution = DefaultResolution
	}
	c := &Coarse{res: resolution}
	c.ms.Store(time.Now().UnixMilli())
	return c
}

// NowMilli returns the cached time in Unix milliseconds. While Run is
// active it lags the real time by at most about one resolution tick (more if
// the refresher goroutine is starved of CPU); otherwise it reads the real
// time. It never goes backwards relative to earlier reads of the cache.
func (c *Coarse) NowMilli() int64 {
	if c.running.Load() {
		return c.ms.Load()
	}
	return time.Now().UnixMilli()
}

// Run refreshes the clock until ctx is cancelled.
func (c *Coarse) Run(ctx context.Context) {
	c.refresh()
	c.running.Store(true)
	defer c.running.Store(false)
	t := time.NewTicker(c.res)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.refresh()
		}
	}
}

func (c *Coarse) refresh() {
	now := time.Now().UnixMilli()
	// Keep the cache monotonic if the wall clock steps back a little.
	if old := c.ms.Load(); now > old {
		c.ms.Store(now)
	}
}
