package replication

import (
	"bytes"
	"math/rand/v2"
	"testing"
)

// TestBacklogMatchesFullHistory checks the ring against a naive copy of the
// whole stream for random write sizes, including writes larger than the
// ring.
func TestBacklogMatchesFullHistory(t *testing.T) {
	for _, size := range []int{1, 7, 64, 1000} {
		rng := rand.New(rand.NewPCG(uint64(size), 42))
		b := newBacklog(size)
		var history []byte
		for i := range 500 {
			p := make([]byte, rng.IntN(size*2+3))
			for j := range p {
				p[j] = byte(rng.IntN(256))
			}
			b.write(p)
			history = append(history, p...)
			if b.end != int64(len(history)) {
				t.Fatalf("size %d write %d: end %d, want %d", size, i, b.end, len(history))
			}
			wantStart := max(0, len(history)-size)
			if b.start() != int64(wantStart) {
				t.Fatalf("size %d write %d: start %d, want %d", size, i, b.start(), wantStart)
			}
			for range 5 {
				off := int64(rng.IntN(len(history) + 1))
				got, ok := b.since(off)
				if wantOK := off >= int64(wantStart); ok != wantOK {
					t.Fatalf("size %d: since(%d) ok=%v, want %v", size, off, ok, wantOK)
				}
				if ok && !bytes.Equal(got, history[off:]) {
					t.Fatalf("size %d: since(%d) = %q, want %q", size, off, got, history[off:])
				}
			}
		}
	}
}

func TestBacklogBounds(t *testing.T) {
	b := newBacklog(4)
	b.write([]byte("abcdef"))
	if _, ok := b.since(1); ok {
		t.Fatal("offset that fell out of the ring must not be served")
	}
	if got, ok := b.since(2); !ok || string(got) != "cdef" {
		t.Fatalf("since(2) = %q, %v", got, ok)
	}
	if got, ok := b.since(6); !ok || len(got) != 0 {
		t.Fatalf("since(end) = %q, %v; want empty and ok", got, ok)
	}
	if _, ok := b.since(7); ok {
		t.Fatal("offset beyond the end must not be served")
	}
	if _, ok := b.since(-1); ok {
		t.Fatal("negative offset must not be served")
	}
	b.resetTo(0)
	if b.end != 0 || b.start() != 0 {
		t.Fatalf("reset: end %d start %d", b.end, b.start())
	}
	// Joining a stream mid-way (after a full sync): history starts there,
	// whatever position in the ring that maps to.
	b.resetTo(103)
	if _, ok := b.since(102); ok {
		t.Fatal("bytes before the join point must not be served")
	}
	b.write([]byte("xyz"))
	if got, ok := b.since(103); !ok || string(got) != "xyz" {
		t.Fatalf("since(103) = %q, %v", got, ok)
	}
}

func TestBacklogDisabledKeepsOffsets(t *testing.T) {
	b := newBacklog(0)
	b.write([]byte("hello"))
	if b.end != 5 {
		t.Fatalf("end = %d, want 5", b.end)
	}
	if _, ok := b.since(4); ok {
		t.Fatal("a disabled backlog holds no history")
	}
	// A replica that is exactly caught up needs nothing, so it can continue.
	if got, ok := b.since(5); !ok || len(got) != 0 {
		t.Fatalf("since(end) = %q, %v", got, ok)
	}
}
