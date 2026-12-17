// Package ring is a consistent-hashing ring with virtual nodes.
//
// Each node is placed on a 64-bit hash circle at VNodes points derived
// from its ID; a key belongs to the first point clockwise from the key's
// hash. Adding or removing one of N nodes moves only about 1/N of the keys,
// and virtual nodes keep the per-node share close to even.
//
// Keys may contain a Redis-style hash tag: if a key has a non-empty
// substring between the first '{' and the next '}', only that substring is
// hashed, so "{user:42}:profile" and "{user:42}:cart" live on the same node
// and can be used together in multi-key commands.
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
	vnodes int
	points []point  // sorted by hash
	nodes  []string // sorted node IDs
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

// HashKey hashes a key, honouring hash tags.
func HashKey(key []byte) uint64 { return xxhash.Sum64(HashTag(key)) }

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

// Owner returns the node that owns key, or "" for an empty ring.
func (r *Ring) Owner(key []byte) string {
	return r.ownerOfHash(HashKey(key))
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
