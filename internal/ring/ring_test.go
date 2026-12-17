package ring

import (
	"fmt"
	"math"
	"testing"
)

func TestEmptyRing(t *testing.T) {
	r := New(0)
	if r.OwnerString("k") != "" || r.Successors([]byte("k"), 2) != nil || r.Len() != 0 {
		t.Fatal("empty ring")
	}
	if r.VNodes() != DefaultVNodes {
		t.Fatal("default vnodes")
	}
}

func TestOwnerDeterministicAcrossProcesses(t *testing.T) {
	a := New(64, "n1", "n2", "n3")
	b := New(64, "n3", "n1", "n2", "n1")
	if !a.Equal(b) {
		t.Fatal("rings with the same nodes must be equal")
	}
	for i := range 1000 {
		k := fmt.Sprint("key", i)
		if a.OwnerString(k) != b.OwnerString(k) {
			t.Fatalf("owner of %s differs", k)
		}
	}
}

func TestDistributionIsEven(t *testing.T) {
	nodes := []string{"n1", "n2", "n3", "n4", "n5"}
	r := New(DefaultVNodes, nodes...)
	counts := map[string]int{}
	const keys = 100_000
	for i := range keys {
		counts[r.OwnerString(fmt.Sprint("user:", i))]++
	}
	mean := float64(keys) / float64(len(nodes))
	for n, c := range counts {
		if dev := math.Abs(float64(c)-mean) / mean; dev > 0.15 {
			t.Errorf("node %s has %d keys (%.1f%% off the mean)", n, c, dev*100)
		}
	}
	sum := 0.0
	for _, s := range r.Shares() {
		sum += s
	}
	if math.Abs(sum-1) > 1e-9 {
		t.Fatalf("shares sum to %f", sum)
	}
}

func TestMinimalMovementOnAddAndRemove(t *testing.T) {
	r := New(DefaultVNodes, "n1", "n2", "n3", "n4")
	r5 := r.Add("n5")
	const keys = 50_000
	moved := 0
	for i := range keys {
		k := fmt.Sprint("k", i)
		before, after := r.OwnerString(k), r5.OwnerString(k)
		if before != after {
			moved++
			if after != "n5" {
				t.Fatalf("key %s moved between old nodes %s -> %s", k, before, after)
			}
		}
	}
	// Ideal is 1/5 = 20%.
	if frac := float64(moved) / keys; frac < 0.12 || frac > 0.28 {
		t.Fatalf("adding a 5th node moved %.1f%% of keys", frac*100)
	}
	back := r5.Remove("n5")
	if !back.Equal(r) {
		t.Fatal("remove did not restore the ring")
	}
	for i := range 1000 {
		k := fmt.Sprint("k", i)
		if back.OwnerString(k) != r.OwnerString(k) {
			t.Fatal("ownership changed after add+remove")
		}
	}
}

func TestAddRemoveIdempotentAndImmutable(t *testing.T) {
	r := New(8, "a")
	if r.Add("a") != r || r.Remove("zz") != r {
		t.Fatal("no-op add/remove should return the same ring")
	}
	r2 := r.Add("b")
	if r.Has("b") || !r2.Has("b") || r2.Len() != 2 {
		t.Fatal("Add must not mutate the receiver")
	}
}

func TestSuccessors(t *testing.T) {
	r := New(32, "a", "b", "c")
	for i := range 200 {
		k := []byte(fmt.Sprint(i))
		s := r.Successors(k, 5)
		if len(s) != 3 || s[0] != r.Owner(k) {
			t.Fatalf("successors %v owner %s", s, r.Owner(k))
		}
		seen := map[string]bool{}
		for _, n := range s {
			if seen[n] {
				t.Fatal("duplicate successor")
			}
			seen[n] = true
		}
		// The second successor is the owner once the first leaves.
		if r.Remove(s[0]).Owner(k) != s[1] {
			t.Fatal("successor order does not match failover order")
		}
	}
}

func TestHashTags(t *testing.T) {
	cases := map[string]string{
		"{user:42}:profile": "user:42",
		"foo{bar}baz":       "bar",
		"{}key":             "{}key",
		"no-tag":            "no-tag",
		"{unterminated":     "{unterminated",
		"a{b}{c}":           "b",
		"{{x}}":             "{x",
	}
	for k, want := range cases {
		if got := string(HashTag([]byte(k))); got != want {
			t.Errorf("HashTag(%q)=%q want %q", k, got, want)
		}
	}
	r := New(DefaultVNodes, "a", "b", "c", "d")
	for i := range 100 {
		tag := fmt.Sprintf("{order:%d}", i)
		if r.OwnerString(tag+":items") != r.OwnerString(tag+":total") {
			t.Fatal("keys sharing a hash tag must share an owner")
		}
	}
}

func TestSlotMatchesRedisCluster(t *testing.T) {
	// Reference values from Redis' CLUSTER KEYSLOT.
	cases := map[string]int{
		"foo":                  12182,
		"bar":                  5061,
		"hello":                866,
		"{user1000}.following": 3443,
		"{user1000}.followers": 3443,
		"123456789":            12739,
	}
	for k, want := range cases {
		if got := Slot([]byte(k)); got != want {
			t.Errorf("Slot(%q)=%d want %d", k, got, want)
		}
	}
}

func TestSlotRangesCoverEverySlotOnce(t *testing.T) {
	r := New(DefaultVNodes, "a", "b", "c")
	ranges := r.SlotRanges()
	next := 0
	for _, rg := range ranges {
		if rg.Start != next || rg.End < rg.Start {
			t.Fatalf("gap or overlap at %+v (expected start %d)", rg, next)
		}
		for s := rg.Start; s <= rg.End; s++ {
			if r.SlotOwner(s) != rg.Node {
				t.Fatalf("slot %d owner mismatch", s)
			}
		}
		next = rg.End + 1
	}
	if next != SlotCount {
		t.Fatalf("ranges end at %d", next)
	}
	// Ranges are arcs between vnode points, so there are at most
	// nodes*vnodes of them (plus one for the wraparound).
	if len(ranges) > 3*DefaultVNodes+1 {
		t.Fatalf("%d ranges", len(ranges))
	}
	if New(8).SlotRanges() != nil {
		t.Fatal("empty ring has no ranges")
	}
}

func TestOwnerMatchesRingWalk(t *testing.T) {
	r := New(DefaultVNodes, "a", "b", "c", "d")
	for i := range 2000 {
		k := []byte(fmt.Sprint("key", i))
		if r.Owner(k) != r.ownerOfHash(HashKey(k)) {
			t.Fatal("slot table disagrees with ring walk")
		}
	}
}

func BenchmarkOwner(b *testing.B) {
	r := New(DefaultVNodes, "n1", "n2", "n3", "n4", "n5", "n6")
	key := []byte("user:1234567")
	for b.Loop() {
		_ = r.Owner(key)
	}
}
