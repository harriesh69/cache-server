// Package ring implements consistent hashing with virtual nodes.
//
// Each physical node is placed on a 64-bit hash ring many times ("virtual
// nodes"). A key belongs to the first virtual node clockwise from the key's
// hash. Compared with hash(key) % N, adding or removing one node only moves
// about 1/N of the keys instead of nearly all of them, and virtual nodes keep
// the load even across physical nodes.
package ring

import (
	"fmt"
	"hash/fnv"
	"sort"
)

type point struct {
	hash uint64
	node string
}

// Ring is immutable after construction, so it is safe for concurrent reads.
type Ring struct {
	points []point
	nodes  []string
}

// New places every node on the ring `replicas` times.
func New(nodes []string, replicas int) *Ring {
	if replicas < 1 {
		replicas = 1
	}
	r := &Ring{nodes: append([]string(nil), nodes...)}
	for _, n := range nodes {
		for i := 0; i < replicas; i++ {
			r.points = append(r.points, point{hash: Hash(fmt.Sprintf("%s#%d", n, i)), node: n})
		}
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i].hash < r.points[j].hash })
	return r
}

// Hash is 64-bit FNV-1a followed by a finalizer that spreads the bits;
// plain FNV clusters similar strings like "node#1" and "node#2".
func Hash(s string) uint64 {
	h := fnv.New64a()
	h.Write([]byte(s))
	x := h.Sum64()
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	x ^= x >> 33
	return x
}

// Nodes returns the physical nodes in configuration order.
func (r *Ring) Nodes() []string { return append([]string(nil), r.nodes...) }

// Lookup returns the node that owns key, skipping nodes for which alive
// returns false. This is how failover works: keys of a dead node fall to the
// next live node clockwise, and every other key stays where it was.
// It returns "" if no node is alive.
func (r *Ring) Lookup(key string, alive func(string) bool) string {
	if len(r.points) == 0 {
		return ""
	}
	h := Hash(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i].hash >= h })
	for i := 0; i < len(r.points); i++ {
		p := r.points[(start+i)%len(r.points)]
		if alive == nil || alive(p.node) {
			return p.node
		}
	}
	return ""
}
