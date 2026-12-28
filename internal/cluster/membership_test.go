package cluster

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/server"
	"github.com/mananbatraa/distributed-cache/internal/store"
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

	// The lost primary came back as a replica, so nobody can tell any more
	// whose history it had. Its empty store must not decide.
	from := func(m Member, epoch uint64) Member {
		m.ReplFrom, m.ReplEpoch = "p", epoch
		return m
	}
	joining := func(m Member) Member { m.Joining = true; return m }
	for _, c := range []struct {
		name string
		live []Member
		self Member
		want string
	}{
		{"any data before none", []Member{at("b", Replica, 0, "X", 3)}, at("a", Replica, 0, "", 0), "b"},
		{"a later epoch before a higher offset", []Member{from(at("b", Replica, 0, "Y", 3), 2)}, from(at("a", Replica, 0, "X", 90), 1), "b"},
		{"data from before a restart of the primary", []Member{from(at("b", Replica, 0, "X", 3), 1)}, from(at("a", Replica, 0, "Y", 90), 1), "b"},
		{"nobody waits for one that is joining", []Member{at("b", Replica, 0, "", 0)}, joining(at("a", Replica, 0, "", 0)), "b"},
		{"the higher offset of one history", []Member{at("b", Replica, 0, "X", 91)}, at("a", Replica, 0, "X", 90), "b"},
		{"the lowest ID if all are the same", []Member{at("b", Replica, 0, "X", 90)}, at("a", Replica, 0, "X", 90), "a"},
	} {
		t.Run("no lost primary: "+c.name, func(t *testing.T) {
			m, _ := newTable(c.self)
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

// A shard whose primary has just died keeps its place on the ring as long as a
// replica can take over, so that no other shard accepts writes for its keys.
func TestShardWaitingForFailoverKeepsItsKeys(t *testing.T) {
	for _, c := range []struct {
		replID  string
		joining bool
		shards  []string
	}{
		{"X", false, []string{"a", "b"}},
		{"", false, []string{"a", "b"}}, // for example a primary that has stepped down
		{"", true, []string{"a"}},       // never takes over
	} {
		m, ft := newTable(member("a", "a", Primary, 0))
		m.Merge([]Member{member("p", "b", Primary, 0)})
		ft.advance(2 * time.Second)
		m.Tick() // p is dead
		r := member("r", "b", Replica, 0)
		r.ReplID, r.Joining = c.replID, c.joining
		m.Merge([]Member{r})
		v := m.View(8)
		if got := v.Ring.Nodes(); !slices.Equal(got, c.shards) {
			t.Errorf("replica with history %q, joining %v: shards %v, want %v", c.replID, c.joining, got, c.shards)
		}
		if _, ok := v.Primaries["b"]; ok {
			t.Error("a dead primary is listed")
		}
	}
}

func TestSuperseded(t *testing.T) {
	replica := func(shard, replID, from string, epoch uint64) Member {
		m := member("r", shard, Replica, 0)
		m.ReplID, m.ReplFrom, m.ReplEpoch = replID, from, epoch
		return m
	}
	for _, c := range []struct {
		name  string
		epoch uint64 // of the primary, whose history is "mine"
		other Member
		want  bool
	}{
		{"in sync", 0, replica("s", "mine", "p", 0), false},
		{"nothing synced yet", 0, replica("s", "", "", 0), false},
		{"data from before a restart of the primary", 0, replica("s", "before", "p", 0), true},
		{"data from a later primary", 1, replica("s", "other", "q", 2), true},
		{"not yet resynced after a failover", 2, replica("s", "before", "q", 1), false},
		{"another primary of the same epoch", 1, replica("s", "other", "q", 1), false},
		{"another shard", 0, replica("t", "before", "p", 0), false},
	} {
		m, ft := newTable(member("p", "s", Primary, c.epoch))
		m.Merge([]Member{c.other})
		if _, got := m.View(8).Superseded("mine"); got != c.want {
			t.Errorf("%s: %v, want %v", c.name, got, c.want)
		}
		ft.advance(2 * time.Second)
		m.Tick()
		if _, got := m.View(8).Superseded("mine"); got {
			t.Errorf("%s: a dead replica counts", c.name)
		}
	}
}

// Two replicas of a shard have lost everything. The one that has just started
// never takes over, so the other one must not leave it to it.
func TestJoiningIsGossiped(t *testing.T) {
	st := store.New(store.Config{})
	for _, role := range []Role{Primary, Replica} {
		c, err := New(Config{
			Self:         member("a", "s", role, 0),
			ReplPosition: func() Position { return Position{ReplID: "X", Offset: 7, Primary: "p", Epoch: 3} },
		}, server.New(server.Config{Store: st}), st)
		if err != nil {
			t.Fatal(err)
		}
		got := c.digest()[0]
		if got.ReplID != "X" || got.ReplOffset != 7 || got.ReplFrom != "p" || got.ReplEpoch != 3 {
			t.Errorf("position not gossiped: %+v", got)
		}
		if got.Joining != (role == Replica) {
			t.Errorf("%s: joining = %v", role, got.Joining)
		}
		c.refresh()
		c.members.UpdateSelf(func(m *Member) { m.Role = Replica })
		if got := c.digest()[0].Joining; got != (role == Replica) {
			t.Errorf("%s that is a replica now: joining = %v", role, got)
		}
		// It sees a primary, but only for a moment between two rounds.
		p := member("p", "s", Primary, 1)
		c.members.Merge([]Member{p})
		c.refresh()
		p.Role, p.Heartbeat = Replica, p.Heartbeat+1
		c.members.Merge([]Member{p})
		c.refresh()
		if c.digest()[0].Joining {
			t.Errorf("%s: still joining after it has seen a primary", role)
		}
	}
}

// A primary answers nothing until it has asked the others whether it was restarted
// and has lost its data. If so, it steps down before it has accepted anything.
func TestPrimaryJoinsBeforeItServes(t *testing.T) {
	for _, restarted := range []bool{false, true} {
		st := store.New(store.Config{})
		c, err := New(Config{
			Self:           member("a", "s", Primary, 0),
			GossipInterval: time.Hour, // only the first round
			ReplPosition:   func() Position { return Position{ReplID: "new"} },
		}, server.New(server.Config{Store: st}), st)
		if err != nil {
			t.Fatal(err)
		}
		if addr, ok := c.Locate([]byte("k"), true, false); ok || addr != "" {
			t.Errorf("before it has joined: %q, %v", addr, ok)
		}
		if restarted {
			r := member("r", "s", Replica, 0)
			r.ReplID, r.ReplFrom = "old", "a"
			c.members.Merge([]Member{r})
		}
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			c.Run(ctx)
		}()
		for end := time.Now().Add(5 * time.Second); !c.joined.Load() && time.Now().Before(end); {
			time.Sleep(time.Millisecond)
		}
		if _, ok := c.Locate([]byte("k"), true, false); ok == restarted {
			t.Errorf("restarted %v: serves %v", restarted, ok)
		}
		cancel()
		<-done
		c.peers.Close()
	}
}

// Two replicas of a shard take over on the two sides of a partition. The one that
// has a complete copy must be the primary afterwards, whatever their IDs are.
func TestReplicaWithDataWinsAfterAPartition(t *testing.T) {
	promote := func(id, replID string) Member {
		st := store.New(store.Config{})
		c, err := New(Config{
			Self:          member(id, "s", Replica, 0),
			FailoverDelay: time.Nanosecond,
			ReplPosition:  func() Position { return Position{ReplID: replID} },
		}, server.New(server.Config{Store: st}), st)
		if err != nil {
			t.Fatal(err)
		}
		p := member("p", "s", Primary, 4)
		c.members.Merge([]Member{p})
		c.refresh()
		p.Role, p.Heartbeat, p.Left = Replica, p.Heartbeat+1, true
		c.members.Merge([]Member{p})
		c.refresh()
		for range 2 { // the first time it only notes that the primary is missing
			c.checkFailover(context.Background())
			time.Sleep(time.Millisecond)
		}
		self := c.members.Self()
		if self.Role != Primary {
			t.Fatalf("%s has not taken over", id)
		}
		return self
	}
	m, _ := newTable(member("x", "other", Primary, 0))
	m.Merge([]Member{promote("a", ""), promote("b", "X")})
	if got := m.View(8).Primaries["s"].ID; got != "b" {
		t.Errorf("the primary is %s, which has nothing", got)
	}
}
