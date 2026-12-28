// Package cluster turns independent dcache nodes into one keyspace.
//
// Membership is gossip-based (heartbeat gossip in the style of van Renesse
// et al.): every node bumps its own heartbeat counter each round and sends
// its member table to a few random peers, which merge it by keeping the
// higher heartbeat per member. A member whose heartbeat has not advanced
// for FailTimeout is considered dead; a node that shuts down gossips a
// "left" flag so it is removed at once.
//
// Members are grouped into shards. Each shard has one primary (the alive
// primary with the highest epoch) and any number of replicas. The ring is
// built from the shards that have an alive primary, so a key belongs to a
// shard, and is served by that shard's primary (and, for reads on
// READONLY connections, by its replicas). When a primary dies, its
// most up-to-date alive replica (highest replication offset, then lowest ID)
// promotes itself with a higher epoch; a returning old primary sees the higher epoch and demotes itself to a replica.
package cluster

import (
	"cmp"
	"slices"
	"sync"
	"time"

	"github.com/mananbatraa/distributed-cache/internal/ring"
)

// Role is a member's role within its shard.
type Role string

// Roles.
const (
	Primary Role = "primary"
	Replica Role = "replica"
)

// Member is the gossiped description of one node.
type Member struct {
	ID    string `json:"id"`
	Addr  string `json:"addr"`
	Shard string `json:"shard"`
	Role  Role   `json:"role"`
	Epoch uint64 `json:"epoch"`
	// Incarnation identifies one run of the process (its start time), so a
	// restarted node's fresh heartbeat counter still beats the old one.
	Incarnation int64  `json:"inc"`
	Heartbeat   uint64 `json:"hb"`
	Left        bool   `json:"left,omitempty"`
	// ReplID and ReplOffset are the member's position in the replication
	// stream. They decide which replica takes over from a failed primary.
	ReplID     string `json:"rid,omitempty"`
	ReplOffset int64  `json:"roff,omitempty"`
	// ReplFrom and ReplEpoch name the primary from which a replica has its
	// data, and the epoch in which that was the primary.
	ReplFrom  string `json:"rfrom,omitempty"`
	ReplEpoch uint64 `json:"repoch,omitempty"`
	// Joining is set by a replica that has seen no primary since it started. It
	// does not take over, so nobody should wait for that.
	Joining bool `json:"joining,omitempty"`
}

// newer reports whether a describes a later state of the member than b.
func newer(a, b Member) bool {
	if a.Incarnation != b.Incarnation {
		return a.Incarnation > b.Incarnation
	}
	return a.Heartbeat > b.Heartbeat
}

// Status is a member's liveness as seen locally.
type Status string

// Liveness states.
const (
	Alive Status = "alive"
	Dead  Status = "dead"
	Gone  Status = "left"
)

type memberState struct {
	Member
	updated time.Time // when Heartbeat last advanced
	status  Status
}

// Membership is the local member table. It is safe for concurrent use.
type Membership struct {
	mu             sync.Mutex
	self           string
	members        map[string]*memberState
	maxEpoch       map[string]uint64 // highest epoch ever seen per shard
	failTimeout    time.Duration
	cleanupTimeout time.Duration
	now            func() time.Time
}

// NewMembership creates a table containing only self.
func NewMembership(self Member, failTimeout time.Duration, now func() time.Time) *Membership {
	if now == nil {
		now = time.Now
	}
	m := &Membership{
		self:           self.ID,
		members:        map[string]*memberState{},
		maxEpoch:       map[string]uint64{},
		failTimeout:    failTimeout,
		cleanupTimeout: 10 * failTimeout,
		now:            now,
	}
	m.members[self.ID] = &memberState{Member: self, updated: now(), status: Alive}
	m.maxEpoch[self.Shard] = self.Epoch
	return m
}

// Self returns the local member.
func (m *Membership) Self() Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.members[m.self].Member
}

// UpdateSelf changes the local member and bumps its heartbeat so the
// change wins everywhere it is gossiped.
func (m *Membership) UpdateSelf(f func(*Member)) Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	s := m.members[m.self]
	f(&s.Member)
	s.Heartbeat++
	s.updated = m.now()
	if s.Epoch > m.maxEpoch[s.Shard] {
		m.maxEpoch[s.Shard] = s.Epoch
	}
	return s.Member
}

// Tick advances the local heartbeat and updates liveness of the others.
// It reports whether any member's status changed.
func (m *Membership) Tick() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	self := m.members[m.self]
	self.Heartbeat++
	self.updated = now
	changed := false
	for id, s := range m.members {
		if id == m.self {
			continue
		}
		age := now.Sub(s.updated)
		switch {
		case s.status == Alive && age > m.failTimeout:
			s.status = Dead
			changed = true
		case s.status != Alive && age > m.cleanupTimeout:
			delete(m.members, id)
		}
	}
	return changed
}

// Digest returns the members worth gossiping: everyone not known dead.
// Dead members are not repeated, so they fade out of the cluster.
func (m *Membership) Digest() []Member {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Member, 0, len(m.members))
	for _, s := range m.members {
		if s.status != Dead {
			out = append(out, s.Member)
		}
	}
	slices.SortFunc(out, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Merge folds a peer's digest into the table and reports whether the
// alive set or any alive member's description changed.
func (m *Membership) Merge(in []Member) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	changed := false
	for _, in := range in {
		if in.ID == "" {
			continue
		}
		if in.Epoch > m.maxEpoch[in.Shard] {
			m.maxEpoch[in.Shard] = in.Epoch
		}
		if in.ID == m.self {
			// Someone remembers a newer heartbeat of ours (we restarted):
			// jump past it so our current state wins.
			s := m.members[m.self]
			if in.Incarnation == s.Incarnation && in.Heartbeat >= s.Heartbeat {
				s.Heartbeat = in.Heartbeat + 1
			}
			continue
		}
		cur, ok := m.members[in.ID]
		if !ok {
			st := Alive
			if in.Left {
				st = Gone
			}
			m.members[in.ID] = &memberState{Member: in, updated: now, status: st}
			changed = changed || st == Alive
			continue
		}
		if !newer(in, cur.Member) {
			continue
		}
		before := cur.Member
		beforeStatus := cur.status
		cur.Member = in
		cur.updated = now
		if in.Left {
			cur.status = Gone
		} else {
			cur.status = Alive
		}
		if cur.status != beforeStatus || before.Addr != in.Addr || before.Role != in.Role ||
			before.Epoch != in.Epoch || before.Shard != in.Shard {
			changed = true
		}
	}
	return changed
}

// MemberInfo is a member plus its local liveness.
type MemberInfo struct {
	Member
	Status   Status
	LastSeen time.Time
}

// Members lists every known member sorted by ID.
func (m *Membership) Members() []MemberInfo {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]MemberInfo, 0, len(m.members))
	for _, s := range m.members {
		out = append(out, MemberInfo{Member: s.Member, Status: s.status, LastSeen: s.updated})
	}
	slices.SortFunc(out, func(a, b MemberInfo) int { return cmp.Compare(a.ID, b.ID) })
	return out
}

// Successor picks the alive replica of shard that should replace its lost
// primary. Data from a later epoch wins, and data from before a restart of a
// primary wins over data from after it, since a restarted primary begins with
// nothing. Then comes the replica that got furthest in the lost primary's
// replication stream, so the fewest acknowledged writes are lost and the other
// replicas, being behind it, can continue from it. Offsets of another history
// say nothing about the lost primary's writes, so such replicas come last. Ties
// go to the lowest ID.
func (m *Membership) Successor(shard string) (Member, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var lost *memberState
	for _, s := range m.members {
		if s.Shard == shard && s.Role == Primary && s.status != Alive && (lost == nil || s.Epoch > lost.Epoch) {
			lost = s
		}
	}
	progress := func(r Member) int64 {
		if lost == nil || lost.ReplID == "" || r.ReplID != lost.ReplID {
			return -1
		}
		return r.ReplOffset
	}
	var best Member
	found := false
	for _, s := range m.members {
		if s.Shard != shard || s.Role != Replica || s.status != Alive || s.Left {
			continue
		}
		d := cmp.Or(
			compareOrigin(s.Member, best),
			cmp.Compare(progress(s.Member), progress(best)),
			// If the lost primary is unknown, for example because it is back
			// as a replica, the furthest one of any history will do.
			cmp.Compare(s.ReplID, best.ReplID),
			cmp.Compare(s.ReplOffset, best.ReplOffset),
		)
		if !found || d > 0 || (d == 0 && s.ID < best.ID) {
			best, found = s.Member, true
		}
	}
	return best, found
}

// compareOrigin orders replicas by where their data is from. The result is
// positive if a should rather take over than b.
func compareOrigin(a, b Member) int {
	hasData := func(m Member) int { return min(len(m.ReplID), 1) }
	stays := func(m Member) int {
		if m.Joining {
			return 0
		}
		return 1
	}
	if a.ReplFrom == "" && b.ReplFrom == "" {
		return cmp.Or(cmp.Compare(hasData(a), hasData(b)), cmp.Compare(stays(a), stays(b)))
	}
	return cmp.Or(
		cmp.Compare(hasData(a), hasData(b)),
		cmp.Compare(stays(a), stays(b)),
		cmp.Compare(a.ReplEpoch, b.ReplEpoch),
		cmp.Compare(b.ReplFrom, a.ReplFrom), // as for primaries of the same epoch
		cmp.Compare(b.ReplID, a.ReplID),     // which begins with the time it was made
	)
}

// MaxEpoch is the highest epoch seen for shard.
func (m *Membership) MaxEpoch(shard string) uint64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.maxEpoch[shard]
}

// View is an immutable snapshot of the cluster layout derived from the
// alive members.
type View struct {
	Self      Member
	Ring      *ring.Ring          // shard names that have an alive primary, or a replica to replace it
	Primaries map[string]Member   // shard -> primary
	Replicas  map[string][]Member // shard -> alive replicas, sorted by ID
	Alive     []Member
}

// View computes the current layout. vnodes configures the ring.
func (m *Membership) View(vnodes int) *View {
	m.mu.Lock()
	defer m.mu.Unlock()
	v := &View{
		Self:      m.members[m.self].Member,
		Primaries: map[string]Member{},
		Replicas:  map[string][]Member{},
	}
	for _, s := range m.members {
		if s.status != Alive || s.Left {
			continue
		}
		v.Alive = append(v.Alive, s.Member)
	}
	slices.SortFunc(v.Alive, func(a, b Member) int { return cmp.Compare(a.ID, b.ID) })
	for _, mem := range v.Alive {
		if mem.Role != Primary {
			continue
		}
		cur, ok := v.Primaries[mem.Shard]
		if !ok || mem.Epoch > cur.Epoch || (mem.Epoch == cur.Epoch && mem.ID < cur.ID) {
			v.Primaries[mem.Shard] = mem
		}
	}
	for _, mem := range v.Alive {
		if p, ok := v.Primaries[mem.Shard]; ok && p.ID == mem.ID {
			continue
		}
		// Losing primaries (stale epoch) are listed as replicas until they
		// demote themselves.
		v.Replicas[mem.Shard] = append(v.Replicas[mem.Shard], mem)
	}
	shards := make([]string, 0, len(v.Primaries))
	for s := range v.Primaries {
		shards = append(shards, s)
	}
	// A shard that waits for a replica to take over keeps its keys. If they
	// went to other shards meanwhile, a write accepted there would later meet
	// the older value on the new primary, and lose (see Cluster.rebalance).
	// That holds for a replica without a complete copy, too: it may have some keys.
	for s, replicas := range v.Replicas {
		_, ok := v.Primaries[s]
		if !ok && slices.ContainsFunc(replicas, func(m Member) bool { return !m.Joining }) {
			shards = append(shards, s)
		}
	}
	v.Ring = ring.New(vnodes, shards...)
	return v
}

// PrimaryOf returns the primary serving key.
func (v *View) PrimaryOf(key []byte) (Member, bool) {
	shard := v.Ring.Owner(key)
	p, ok := v.Primaries[shard]
	return p, ok
}

// Owns reports whether self serves key.
func (v *View) Owns(key []byte) bool {
	p, ok := v.PrimaryOf(key)
	return ok && p.ID == v.Self.ID
}

// Superseded returns a replica whose data shows that self, whose own replication
// ID is replID, should not be the primary of its shard any more: the data is from
// a later epoch, or it came from self but from an earlier run of the process. In
// the second case self was restarted so quickly that nobody declared it dead, and
// has lost what the replica still has.
func (v *View) Superseded(replID string) (Member, bool) {
	for _, m := range v.Alive {
		if m.Shard != v.Self.Shard || m.ID == v.Self.ID || m.Role != Replica || m.ReplID == "" {
			continue
		}
		if m.ReplEpoch > v.Self.Epoch ||
			m.ReplEpoch == v.Self.Epoch && m.ReplFrom == v.Self.ID && m.ReplID != replID {
			return m, true
		}
	}
	return Member{}, false
}

// IsPrimary reports whether self is the elected primary of its shard.
func (v *View) IsPrimary() bool {
	p, ok := v.Primaries[v.Self.Shard]
	return ok && p.ID == v.Self.ID
}
