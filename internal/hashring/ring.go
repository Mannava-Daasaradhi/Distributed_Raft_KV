// Package hashring is a consistent-hash ring with virtual nodes, used to map
// keys to the Raft group responsible for them. (In the single-group version of
// this project it's exercised by tests; multi-group sharding is the stretch goal.)
package hashring

import (
	"hash/crc32"
	"sort"
	"strconv"
	"sync"
)

// Ring is a consistent-hash ring. Each physical node is placed at `vnodes`
// positions to smooth distribution.
type Ring struct {
	mu      sync.RWMutex
	vnodes  int
	points  []uint32          // sorted hash positions on the ring
	owner   map[uint32]string // position -> physical node id
	members map[string]bool
}

// New returns a ring with the given number of virtual nodes per physical node.
func New(vnodes int) *Ring {
	if vnodes <= 0 {
		vnodes = 100
	}
	return &Ring{
		vnodes:  vnodes,
		owner:   make(map[uint32]string),
		members: make(map[string]bool),
	}
}

// hash maps an arbitrary string to a ring position. (Provided.)
func hash(s string) uint32 { return crc32.ChecksumIEEE([]byte(s)) }

// vnodeKey is the label hashed for the i-th virtual node of a physical node.
func vnodeKey(node string, i int) string { return node + "#" + strconv.Itoa(i) }

// Add places a physical node on the ring at `vnodes` positions.
//
// TODO(you): implement. For i in [0,vnodes): compute p = hash(vnodeKey(node,i)),
// record owner[p]=node, and insert p into the sorted `points` slice. Mark the
// node in `members`. Keep `points` sorted (append then sort.Slice, or insert in
// place). Consistent hashing's whole value is that adding a node only moves
// ~1/N of keys — verify that with ring_test.go.
func (r *Ring) Add(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.members[node] {
		return
	}
	r.members[node] = true
	for i := 0; i < r.vnodes; i++ {
		p := hash(vnodeKey(node, i))
		r.owner[p] = node
		r.points = append(r.points, p)
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i] < r.points[j] })
}

// Remove deletes a physical node and all its virtual nodes from the ring.
// TODO(you): inverse of Add — drop its positions from `points`/`owner`/`members`.
func (r *Ring) Remove(node string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.members[node] {
		return
	}
	delete(r.members, node)
	kept := r.points[:0]
	for _, p := range r.points {
		if r.owner[p] == node {
			delete(r.owner, p)
			continue
		}
		kept = append(kept, p)
	}
	r.points = kept
}

// Get returns the physical node that owns `key`: the first ring position
// clockwise from hash(key), wrapping around.
// TODO(you): binary-search `points` (sort.Search) for the first position >=
// hash(key); wrap to points[0] if none; return owner[that position]. Return ""
// if the ring is empty.
func (r *Ring) Get(key string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	if len(r.points) == 0 {
		return ""
	}
	h := hash(key)
	// First ring position clockwise from h; wrap to the start if past the end.
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i] >= h })
	if i == len(r.points) {
		i = 0
	}
	return r.owner[r.points[i]]
}

// Members returns the current physical nodes (sorted). (Provided.)
func (r *Ring) Members() []string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]string, 0, len(r.members))
	for m := range r.members {
		out = append(out, m)
	}
	sort.Strings(out)
	return out
}
