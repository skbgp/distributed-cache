package dc

import (
	"fmt"
	"testing"
)

// keys spread roughly evenly across nodes, which is what vnodes buy us.
func TestRingBalance(t *testing.T) {
	r := NewRing(150)
	nodes := []string{"a:1", "b:2", "c:3", "d:4"}
	for _, n := range nodes {
		r.Add(n)
	}
	count := map[string]int{}
	const total = 20000
	for i := 0; i < total; i++ {
		owner := r.Lookup(fmt.Sprintf("key-%d", i), 1, nil)[0]
		count[owner]++
	}
	ideal := total / len(nodes)
	for n, c := range count {
		if c < ideal*7/10 || c > ideal*13/10 { // within +-30% of fair share
			t.Errorf("node %s got %d keys, ideal ~%d", n, c, ideal)
		}
	}
	t.Logf("distribution over %d keys: %v", total, count)
}

// the headline property: adding a 5th node to a 4-node cluster should move
// about 1/5 of the keys, not almost all of them like hash%N would.
func TestAddNodeMovesFewKeys(t *testing.T) {
	r := NewRing(150)
	for _, n := range []string{"a:1", "b:2", "c:3", "d:4"} {
		r.Add(n)
	}
	const total = 20000
	before := make([]string, total)
	for i := 0; i < total; i++ {
		before[i] = r.Lookup(fmt.Sprintf("key-%d", i), 1, nil)[0]
	}

	r.Add("e:5")

	moved := 0
	for i := 0; i < total; i++ {
		if r.Lookup(fmt.Sprintf("key-%d", i), 1, nil)[0] != before[i] {
			moved++
		}
	}
	pct := float64(moved) * 100 / total
	t.Logf("keys moved after adding 5th node: %.1f%% (ideal 20%%)", pct)
	if pct > 30 {
		t.Errorf("moved %.1f%% of keys, expected ~20%%", pct)
	}
}

// same experiment with naive hash%N, to show what we avoided.
func TestModuloMovesAlmostEverything(t *testing.T) {
	const total = 20000
	moved := 0
	for i := 0; i < total; i++ {
		k := fmt.Sprintf("key-%d", i)
		if hashKey(k)%4 != hashKey(k)%5 {
			moved++
		}
	}
	pct := float64(moved) * 100 / total
	t.Logf("hash%%N moved %.1f%% of keys going 4 -> 5 nodes", pct)
	if pct < 60 {
		t.Errorf("expected modulo to move most keys, got %.1f%%", pct)
	}
}

// Lookup must return rf distinct nodes, and must skip ones marked dead.
func TestLookupDistinctAndFiltered(t *testing.T) {
	r := NewRing(50)
	for _, n := range []string{"a:1", "b:2", "c:3"} {
		r.Add(n)
	}
	got := r.Lookup("hello", 3, nil)
	if len(got) != 3 {
		t.Fatalf("want 3 replicas, got %v", got)
	}
	seen := map[string]bool{}
	for _, n := range got {
		if seen[n] {
			t.Fatalf("duplicate replica in %v", got)
		}
		seen[n] = true
	}
	dead := got[0]
	live := r.Lookup("hello", 3, func(n string) bool { return n != dead })
	for _, n := range live {
		if n == dead {
			t.Fatalf("dead node %s still returned in %v", dead, live)
		}
	}
}
