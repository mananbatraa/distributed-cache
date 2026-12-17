package clock

import (
	"context"
	"testing"
	"time"
)

func TestCoarseReadsRealTimeWhenNotRunning(t *testing.T) {
	c := NewCoarse(time.Hour) // would be stale for an hour if it were cached
	time.Sleep(5 * time.Millisecond)
	if d := time.Now().UnixMilli() - c.NowMilli(); d < 0 || d > 2 {
		t.Fatalf("idle clock off by %dms", d)
	}
}

func TestCoarseTracksRealTimeWhileRunning(t *testing.T) {
	c := NewCoarse(time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	waitFor(t, c.running.Load)
	prev := c.NowMilli()
	deadline := time.Now().Add(100 * time.Millisecond)
	maxLag := int64(0)
	for time.Now().Before(deadline) {
		real := time.Now().UnixMilli()
		got := c.NowMilli()
		if got < prev {
			t.Fatalf("clock went backwards: %d after %d", got, prev)
		}
		prev = got
		maxLag = max(maxLag, real-got)
		time.Sleep(200 * time.Microsecond)
	}
	// Generous bound: the race detector and loaded CI runners delay ticks.
	if maxLag > 50 {
		t.Fatalf("cached clock lagged real time by %dms", maxLag)
	}
	if prev < time.Now().UnixMilli()-50 {
		t.Fatal("cached clock stopped advancing")
	}
}

func TestCoarseFallsBackAfterStop(t *testing.T) {
	c := NewCoarse(time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Run(ctx); close(done) }()
	waitFor(t, c.running.Load)
	cancel()
	<-done
	time.Sleep(5 * time.Millisecond)
	if d := time.Now().UnixMilli() - c.NowMilli(); d < 0 || d > 2 {
		t.Fatalf("stopped clock off by %dms", d)
	}
}

func TestRefreshIsMonotonic(t *testing.T) {
	c := NewCoarse(time.Millisecond)
	future := time.Now().UnixMilli() + 10_000
	c.ms.Store(future) // as if the wall clock stepped back by 10s
	c.refresh()
	if got := c.ms.Load(); got != future {
		t.Fatalf("refresh moved the cache back to %d", got)
	}
}

func waitFor(t *testing.T, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out")
		}
		time.Sleep(time.Millisecond)
	}
}

func BenchmarkCoarseNowMilli(b *testing.B) {
	c := NewCoarse(time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go c.Run(ctx)
	for !c.running.Load() {
		time.Sleep(time.Millisecond)
	}
	for b.Loop() {
		_ = c.NowMilli()
	}
}

func BenchmarkTimeNowUnixMilli(b *testing.B) {
	for b.Loop() {
		_ = time.Now().UnixMilli()
	}
}
