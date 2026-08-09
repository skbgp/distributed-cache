package dc

import (
	"hash/crc32"
	"sort"
	"strconv"
)

// Ring is a consistent-hash ring. Node addresses and keys are hashed onto the
// same 32-bit circle; a key belongs to the first node clockwise from its hash.
// Each node is placed at vnodes points so load spreads evenly and so removing
// a node scatters its keys over everyone instead of dumping them on one peer.
type Ring struct {
	vnodes int
	points []uint32          // sorted positions on the circle
	owner  map[uint32]string // position -> node address
}

func NewRing(vnodes int) *Ring {
	return &Ring{vnodes: vnodes, owner: map[uint32]string{}}
}

func hashKey(s string) uint32 { return crc32.ChecksumIEEE([]byte(s)) }

func (r *Ring) Add(node string) {
	for i := 0; i < r.vnodes; i++ {
		p := hashKey(node + "#" + strconv.Itoa(i))
		if _, taken := r.owner[p]; taken {
			continue // hash collision, just skip this replica
		}
		r.owner[p] = node
		r.points = append(r.points, p)
	}
	sort.Slice(r.points, func(i, j int) bool { return r.points[i] < r.points[j] })
}

func (r *Ring) Remove(node string) {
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

// Lookup returns up to n distinct nodes for key, walking clockwise from the
// key's hash. ok filters out nodes we believe are down (nil accepts all), so a
// dead replica is replaced by the next live node rather than failing the write.
func (r *Ring) Lookup(key string, n int, ok func(string) bool) []string {
	if len(r.points) == 0 {
		return nil
	}
	h := hashKey(key)
	start := sort.Search(len(r.points), func(i int) bool { return r.points[i] >= h })
	var out []string
	seen := map[string]bool{}
	for i := 0; i < len(r.points) && len(out) < n; i++ {
		node := r.owner[r.points[(start+i)%len(r.points)]]
		if seen[node] {
			continue
		}
		seen[node] = true
		if ok == nil || ok(node) {
			out = append(out, node)
		}
	}
	return out
}

func (r *Ring) Nodes() []string {
	set := map[string]bool{}
	for _, n := range r.owner {
		set[n] = true
	}
	out := make([]string, 0, len(set))
	for n := range set {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}
