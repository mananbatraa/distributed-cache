package cluster

import (
	"slices"
	"testing"
	"time"
)

type fakeTime struct{ t time.Time }

func (f *fakeTime) now() time.Time          { return f.t }
func (f *fakeTime) advance(d time.Duration) { f.t = f.t.Add(d) }

func member(id, shard string, role Role, epoch uint64) Member {
	return Member{ID: id, Addr: id + ":6379", Shard: shard, Role: role, Epoch: epoch, Incarnation: 1, Heartbeat: 1}
}

func newTable(self Member) (*Membership, *fakeTime) {
	ft := &fakeTime{t: time.Unix(1_700_000_000, 0)}
	return NewMembership(self, time.Second, ft.now), ft
}

func ids(ms []Member) []string {
	out := make([]string, len(ms))
	for i, m := range ms {
		out[i] = m.ID
	}
	return out
}

func TestMergeAddsAndUpdatesByHeartbeat(t *testing.T) {
	m, _ := newTable(member("a", "a", Primary, 0))
	b := member("b", "b", Primary, 0)
	if !m.Merge([]Member{b}) {
		t.Fatal("adding a member is a change")
	}
	if m.Merge([]Member{b}) {
		t.Fatal("same heartbeat is not a change")
	}
	b.Heartbeat = 5
	if m.Merge([]Member{b}) {
		t.Fatal("a newer heartbeat alone is not a layout change")
	}
	stale := b
	stale.Heartbeat = 3
	stale.Addr = "elsewhere:1"
	m.Merge([]Member{stale})
	if got := m.View(8).Primaries["b"].Addr; got != "b:6379" {
		t.Fatalf("stale update applied: %s", got)
	}
	b.Heartbeat = 6
	b.Addr = "moved:1"
	if !m.Merge([]Member{b}) || m.View(8).Primaries["b"].Addr != "moved:1" {
		t.Fatal("address change not applied")
	}
}

func TestFailureDetectionAndCleanup(t *testing.T) {
	m, ft := newTable(member("a", "a", Primary, 0))
	m.Merge([]Member{member("b", "b", Primary, 0), member("c", "c", Primary, 0)})
	if v := m.View(8); v.Ring.Len() != 3 {
		t.Fatalf("ring %v", v.Ring.Nodes())
	}
	ft.advance(600 * time.Millisecond)
	c := member("c", "c", Primary, 0)
	c.Heartbeat = 2
	m.Merge([]Member{c}) // c is still beating, b is silent
	ft.advance(600 * time.Millisecond)
	if !m.Tick() {
		t.Fatal("b should be declared dead")
	}
	v := m.View(8)
	if slices.Contains(v.Ring.Nodes(), "b") || !slices.Contains(v.Ring.Nodes(), "c") {
		t.Fatalf("ring after failure: %v", v.Ring.Nodes())
	}
	if slices.Contains(ids(m.Digest()), "b") {
		t.Fatal("dead members must not be gossiped")
	}
	// A stale copy of b from a slow peer does not resurrect it...
	m.Merge([]Member{member("b", "b", Primary, 0)})
	if slices.Contains(m.View(8).Ring.Nodes(), "b") {
		t.Fatal("stale gossip resurrected a dead member")
	}
	// ...but a newer heartbeat does (the node was only partitioned).
	b := member("b", "b", Primary, 0)
	b.Heartbeat = 9
	if !m.Merge([]Member{b}) || !slices.Contains(m.View(8).Ring.Nodes(), "b") {
		t.Fatal("recovered member not re-added")
	}
	ft.advance(2 * time.Second)
	m.Tick()
	ft.advance(11 * time.Second)
	m.Tick()
	for _, mi := range m.Members() {
		if mi.ID == "b" {
			t.Fatal("dead member not cleaned up")
		}
	}
}

func TestRestartedNodeWinsWithNewIncarnation(t *testing.T) {
	m, ft := newTable(member("a", "a", Primary, 0))
	old := member("b", "b", Primary, 0)
	old.Heartbeat = 1000
	m.Merge([]Member{old})
	ft.advance(2 * time.Second)
	m.Tick() // b dead
	restarted := member("b", "b", Primary, 0)
	restarted.Incarnation = 2
	restarted.Heartbeat = 1
	restarted.Addr = "new:1"
	if !m.Merge([]Member{restarted}) || m.View(8).Primaries["b"].Addr != "new:1" {
		t.Fatal("restarted node with a new incarnation must win over its old heartbeat")
	}
}

func TestLeftMemberRemovedImmediately(t *testing.T) {
	m, _ := newTable(member("a", "a", Primary, 0))
	b := member("b", "b", Primary, 0)
	m.Merge([]Member{b})
	b.Heartbeat++
	b.Left = true
	if !m.Merge([]Member{b}) {
		t.Fatal("leaving is a change")
	}
	if m.View(8).Ring.Len() != 1 {
		t.Fatal("left member still on the ring")
	}
}

func TestSelfNeverOverwrittenByGossip(t *testing.T) {
	m, _ := newTable(member("a", "a", Primary, 0))
	evil := member("a", "a", Replica, 0)
	evil.Heartbeat = 50
	m.Merge([]Member{evil})
	self := m.Self()
	if self.Role != Primary || self.Heartbeat <= 50 {
		t.Fatalf("self %+v", self)
	}
}

func TestPrimaryElectionByEpoch(t *testing.T) {
	m, _ := newTable(member("r1", "s1", Replica, 0))
	m.Merge([]Member{member("p1", "s1", Primary, 1), member("p1b", "s1", Primary, 3), member("p2", "s2", Primary, 0)})
	v := m.View(8)
	if v.Primaries["s1"].ID != "p1b" {
		t.Fatalf("primary of s1 = %s, want highest epoch p1b", v.Primaries["s1"].ID)
	}
	if got := ids(v.Replicas["s1"]); !slices.Equal(got, []string{"p1", "r1"}) {
		t.Fatalf("replicas of s1 = %v", got)
	}
	if v.Ring.Len() != 2 || v.IsPrimary() {
		t.Fatal("view")
	}
	if m.MaxEpoch("s1") != 3 {
		t.Fatal("max epoch")
	}
	// Equal epochs: lowest ID wins, deterministically on every node.
	m2, _ := newTable(member("x", "s", Primary, 2))
	m2.Merge([]Member{member("w", "s", Primary, 2)})
	if m2.View(8).Primaries["s"].ID != "w" {
		t.Fatal("tie break")
	}
}

func TestUpdateSelfBumpsHeartbeatAndEpoch(t *testing.T) {
	m, _ := newTable(member("r", "s", Replica, 0))
	before := m.Self().Heartbeat
	got := m.UpdateSelf(func(mm *Member) { mm.Role = Primary; mm.Epoch = 4 })
	if got.Heartbeat != before+1 || got.Role != Primary || m.MaxEpoch("s") != 4 {
		t.Fatalf("%+v", got)
	}
	if !m.View(8).IsPrimary() {
		t.Fatal("self should be primary")
	}
}

func TestSuccessorIsMostUpToDateReplica(t *testing.T) {
	at := func(id string, role Role, epoch uint64, replID string, off int64) Member {
		m := member(id, "s", role, epoch)
		m.ReplID, m.ReplOffset = replID, off
		return m
	}
	dead := func(id string, epoch uint64, replID string) Member { return at(id, Primary, epoch, replID, 0) }
	cases := []struct {
		name string
		lost []Member // primaries that died
		live []Member // replicas besides a
		self Member
		want string
	}{
		{"highest offset", []Member{dead("p", 1, "X")}, []Member{at("b", Replica, 0, "X", 90), at("c", Replica, 0, "X", 80)}, at("a", Replica, 0, "X", 70), "b"},
		{"tie goes to the lowest ID", []Member{dead("p", 1, "X")}, []Member{at("b", Replica, 0, "X", 90)}, at("a", Replica, 0, "X", 90), "a"},
		{"offsets of another history do not count", []Member{dead("p", 1, "X")}, []Member{at("b", Replica, 0, "old", 9000)}, at("a", Replica, 0, "X", 1), "a"},
		{"a replica without a completed sync comes last", []Member{dead("p", 1, "X")}, []Member{at("b", Replica, 0, "X", 0)}, at("a", Replica, 0, "", 0), "b"},
		{"the latest primary's history decides", []Member{dead("p", 1, "old"), dead("q", 2, "X")}, []Member{at("b", Replica, 0, "X", 5)}, at("a", Replica, 0, "old", 50), "b"},
		{"unknown positions fall back to the lowest ID", []Member{dead("p", 1, "")}, []Member{at("b", Replica, 0, "", 0)}, at("a", Replica, 0, "", 0), "a"},
		{"other shards are ignored", []Member{dead("p", 1, "X")}, []Member{{ID: "0", Shard: "t", Role: Replica, ReplID: "X", ReplOffset: 99, Heartbeat: 1}}, at("a", Replica, 0, "X", 1), "a"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			m, ft := newTable(c.self)
			m.Merge(c.lost)
			ft.advance(2 * time.Second)
			m.Tick() // the primaries are dead now
			m.Merge(c.live)
			if got, ok := m.Successor("s"); !ok || got.ID != c.want {
				t.Fatalf("successor %q, want %q", got.ID, c.want)
			}
		})
	}
	m, _ := newTable(member("p", "s", Primary, 0))
	if s, ok := m.Successor("s"); ok {
		t.Fatalf("shard without replicas has successor %q", s.ID)
	}
}
