// Package ring is a consistent-hashing ring with virtual nodes.
//
// Each node is placed on a 64-bit hash circle at VNodes points derived
// from its ID; a key belongs to the first point clockwise from the key's
// hash. Adding or removing one of N nodes moves only about 1/N of the keys,
// and virtual nodes keep the per-node share close to even.
//
// Keys are first mapped to one of the 16384 Redis Cluster hash slots
// (CRC16 of the key or of its {hash tag}), and slot s sits at position
// s<<50 on the circle, i.e. slots are laid out in order around the ring.
// Ownership is therefore decided per slot, and each arc between two
// virtual-node points is one contiguous slot range. That keeps the ring a
// classic consistent-hash ring while letting dcache describe its layout to
// standard Redis Cluster clients (CLUSTER SLOTS / CLUSTER SHARDS), so
// go-redis' ClusterClient and redis-cli -c route keys without any
// dcache-specific code.
//
// Hash tags work as in Redis Cluster: "{user:42}:profile" and
// "{user:42}:cart" hash to the same slot, hence the same node, and can be
// used together in multi-key commands.
//
// The ring is immutable; Add and Remove return a new ring, so readers never
// need a lock.
package ring

import (
	"slices"
	"sort"
	"strconv"

	"github.com/cespare/xxhash/v2"
)

// DefaultVNodes is the number of points per node. 160 is the classic
// ketama choice: with 5 nodes the largest share is within a few percent of
// the mean.
const DefaultVNodes = 160

type point struct {
	hash uint64
	node string
}

// Ring maps keys to node IDs.
type Ring struct {
	vnodes    int
	points    []point  // sorted by hash
	nodes     []string // sorted node IDs
	slotOwner []uint16 // index into nodes for each slot; nil for an empty ring
}

// New returns a ring with the given nodes. vnodes <= 0 means DefaultVNodes.
func New(vnodes int, nodes ...string) *Ring {
	if vnodes <= 0 {
		vnodes = DefaultVNodes
	}
	r := &Ring{vnodes: vnodes}
	return r.with(dedupe(nodes))
}

func dedupe(nodes []string) []string {
	out := slices.Clone(nodes)
	slices.Sort(out)
	return slices.Compact(out)
}

func (r *Ring) with(nodes []string) *Ring {
	nr := &Ring{vnodes: r.vnodes, nodes: nodes}
	nr.points = make([]point, 0, len(nodes)*r.vnodes)
	buf := make([]byte, 0, 64)
	for _, n := range nodes {
		for i := range r.vnodes {
			buf = append(append(append(buf[:0], n...), '#'), strconv.Itoa(i)...)
			nr.points = append(nr.points, point{hash: xxhash.Sum64(buf), node: n})
		}
	}
	// Ties (astronomically unlikely) are broken by node ID so every process
	// builds exactly the same ring.
	sort.Slice(nr.points, func(i, j int) bool {
		a, b := nr.points[i], nr.points[j]
		if a.hash != b.hash {
			return a.hash < b.hash
		}
		return a.node < b.node
	})
	if len(nodes) > 0 {
		idx := make(map[string]uint16, len(nodes))
		for i, n := range nodes {
			idx[n] = uint16(i)
		}
		nr.slotOwner = make([]uint16, SlotCount)
		for s := range SlotCount {
			nr.slotOwner[s] = idx[nr.ownerOfHash(SlotHash(s))]
		}
	}
	return nr
}

// Add returns a ring that also contains node.
func (r *Ring) Add(node string) *Ring {
	if r.Has(node) {
		return r
	}
	return r.with(dedupe(append(slices.Clone(r.nodes), node)))
}

// Remove returns a ring without node.
func (r *Ring) Remove(node string) *Ring {
	if !r.Has(node) {
		return r
	}
	out := make([]string, 0, len(r.nodes)-1)
	for _, n := range r.nodes {
		if n != node {
			out = append(out, n)
		}
	}
	return r.with(out)
}

// Has reports whether node is on the ring.
func (r *Ring) Has(node string) bool {
	_, ok := slices.BinarySearch(r.nodes, node)
	return ok
}

// Nodes returns the sorted node IDs.
func (r *Ring) Nodes() []string { return slices.Clone(r.nodes) }

// Len is the number of nodes.
func (r *Ring) Len() int { return len(r.nodes) }

// VNodes is the number of points per node.
func (r *Ring) VNodes() int { return r.vnodes }

// Equal reports whether both rings have the same nodes and vnode count.
func (r *Ring) Equal(o *Ring) bool {
	return o != nil && r.vnodes == o.vnodes && slices.Equal(r.nodes, o.nodes)
}

// slotShift spreads the 16384 slots evenly over the 64-bit circle.
const slotShift = 64 - 14

// SlotHash is the ring position of a slot: slots are laid out in order, so
// the arc owned by a virtual node is a contiguous slot range.
func SlotHash(slot int) uint64 { return uint64(slot)<<slotShift | 1<<(slotShift-1) }

// HashKey is the ring position of a key.
func HashKey(key []byte) uint64 { return SlotHash(Slot(key)) }

// HashTag returns the part of key that is hashed: the content of the first
// {...} if it is non-empty, otherwise the whole key (Redis Cluster rules).
func HashTag(key []byte) []byte {
	for i, c := range key {
		if c != '{' {
			continue
		}
		for j := i + 1; j < len(key); j++ {
			if key[j] == '}' {
				if j == i+1 {
					return key
				}
				return key[i+1 : j]
			}
		}
		return key
	}
	return key
}

// Owner returns the node that owns key, or "" for an empty ring. It is a
// table lookup: O(1) after hashing the key.
func (r *Ring) Owner(key []byte) string {
	return r.SlotOwner(Slot(key))
}

// SlotOwner returns the node that owns a slot, or "" for an empty ring.
func (r *Ring) SlotOwner(slot int) string {
	if r.slotOwner == nil {
		return ""
	}
	return r.nodes[r.slotOwner[slot]]
}

// SlotRange is an inclusive range of slots owned by one node.
type SlotRange struct {
	Start, End int
	Node       string
}

// SlotRanges returns the ring as contiguous slot ranges in slot order.
func (r *Ring) SlotRanges() []SlotRange {
	if r.slotOwner == nil {
		return nil
	}
	var out []SlotRange
	for s := 0; s < SlotCount; s++ {
		n := r.nodes[r.slotOwner[s]]
		if len(out) > 0 && out[len(out)-1].Node == n {
			out[len(out)-1].End = s
			continue
		}
		out = append(out, SlotRange{Start: s, End: s, Node: n})
	}
	return out
}

// OwnerString is Owner for string keys.
func (r *Ring) OwnerString(key string) string { return r.Owner([]byte(key)) }

func (r *Ring) ownerOfHash(h uint64) string {
	if len(r.points) == 0 {
		return ""
	}
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	if i == len(r.points) {
		i = 0
	}
	return r.points[i].node
}

// Successors returns up to n distinct nodes for key in ring order: the
// owner first, then the nodes that would take over if it left.
func (r *Ring) Successors(key []byte, n int) []string {
	if len(r.points) == 0 || n <= 0 {
		return nil
	}
	if n > len(r.nodes) {
		n = len(r.nodes)
	}
	h := HashKey(key)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	out := make([]string, 0, n)
	for k := 0; len(out) < n && k < len(r.points); k++ {
		p := r.points[(i+k)%len(r.points)]
		if !slices.Contains(out, p.node) {
			out = append(out, p.node)
		}
	}
	return out
}

// Shares returns the fraction of the hash space each node owns. It is used
// by tests, INFO and the README to show how even the distribution is.
func (r *Ring) Shares() map[string]float64 {
	out := make(map[string]float64, len(r.nodes))
	if len(r.points) == 0 {
		return out
	}
	const space = float64(1<<63) * 2
	for i, p := range r.points {
		var prev uint64
		if i == 0 {
			prev = r.points[len(r.points)-1].hash
		} else {
			prev = r.points[i-1].hash
		}
		// Arc (prev, p.hash] belongs to p.node; uint64 wraparound handles i==0.
		out[p.node] += float64(p.hash-prev) / space
	}
	if len(r.points) == 1 {
		out[r.points[0].node] = 1
	}
	return out
}
