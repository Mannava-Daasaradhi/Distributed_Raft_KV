package hashring

import (
	"fmt"
	"testing"
)

// Tests for the consistent-hash ring: stable key mapping and minimal rehash on
// membership change.

func TestRing_GetIsStableAndCovers(t *testing.T) {
	r := New(150)
	for _, n := range []string{"node-a", "node-b", "node-c"} {
		r.Add(n)
	}
	// Every key maps to some member, and the mapping is deterministic.
	for i := 0; i < 100; i++ {
		k := fmt.Sprintf("key-%d", i)
		a := r.Get(k)
		b := r.Get(k)
		if a == "" {
			t.Fatalf("key %q mapped to no node", k)
		}
		if a != b {
			t.Fatalf("key %q unstable: %q then %q", k, a, b)
		}
	}
}

func TestRing_MinimalRehashOnAdd(t *testing.T) {
	r := New(200)
	for _, n := range []string{"node-a", "node-b", "node-c"} {
		r.Add(n)
	}
	keys := make([]string, 2000)
	before := make(map[string]string, len(keys))
	for i := range keys {
		keys[i] = fmt.Sprintf("key-%d", i)
		before[keys[i]] = r.Get(keys[i])
	}

	r.Add("node-d") // adding a 4th node should move ~1/4 of keys, not most.

	moved := 0
	for _, k := range keys {
		if r.Get(k) != before[k] {
			moved++
		}
	}
	frac := float64(moved) / float64(len(keys))
	// Consistent hashing guarantees this is ~1/N; allow slack for variance.
	if frac > 0.45 {
		t.Fatalf("rehash moved %.0f%% of keys; consistent hashing should move ~25%%", frac*100)
	}
}

func TestRing_RemoveNode(t *testing.T) {
	r := New(150)
	for _, n := range []string{"node-a", "node-b", "node-c"} {
		r.Add(n)
	}
	r.Remove("node-b")

	if got := r.Members(); len(got) != 2 {
		t.Fatalf("members after remove = %v, want 2", got)
	}
	// No key may map to the removed node anymore.
	for i := 0; i < 500; i++ {
		if owner := r.Get(fmt.Sprintf("key-%d", i)); owner == "node-b" {
			t.Fatalf("key-%d still maps to removed node-b", i)
		}
	}
	// Removing every node leaves an empty ring.
	r.Remove("node-a")
	r.Remove("node-c")
	if owner := r.Get("anything"); owner != "" {
		t.Fatalf("empty ring returned %q, want \"\"", owner)
	}
}
