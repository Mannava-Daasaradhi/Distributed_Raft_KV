package kv

import "testing"

func apply(s *Store, c Command) Result {
	return DecodeResult(s.Apply(EncodeCommand(c)))
}

func TestStore_SetGetDelete(t *testing.T) {
	s := NewStore()

	if r := apply(s, Command{Op: "SET", Key: "k", Value: "v"}); !r.Found || r.Value != "v" {
		t.Fatalf("SET result = %+v", r)
	}
	if r := apply(s, Command{Op: "GET", Key: "k"}); !r.Found || r.Value != "v" {
		t.Fatalf("GET after SET = %+v, want v", r)
	}
	if r := apply(s, Command{Op: "DELETE", Key: "k"}); !r.Found {
		t.Fatalf("DELETE of existing key = %+v, want Found", r)
	}
	if r := apply(s, Command{Op: "GET", Key: "k"}); r.Found {
		t.Fatalf("GET after DELETE = %+v, want not found", r)
	}
}

// A duplicate command (same ClientID+SeqNum, e.g. a client retry after a leader
// change) must return the cached result rather than re-executing (§8). We make
// that observable with DELETE: a second real DELETE would report Found=false.
func TestStore_DedupReturnsCachedResult(t *testing.T) {
	s := NewStore()
	apply(s, Command{Op: "SET", Key: "k", Value: "v", ClientID: "c", SeqNum: 1})

	first := apply(s, Command{Op: "DELETE", Key: "k", ClientID: "c", SeqNum: 2})
	if !first.Found {
		t.Fatalf("first DELETE = %+v, want Found", first)
	}
	dup := apply(s, Command{Op: "DELETE", Key: "k", ClientID: "c", SeqNum: 2})
	if !dup.Found {
		t.Fatalf("duplicate DELETE = %+v, want cached Found=true (not re-applied)", dup)
	}
}

func TestStore_SnapshotRestore(t *testing.T) {
	s := NewStore()
	apply(s, Command{Op: "SET", Key: "a", Value: "1"})
	apply(s, Command{Op: "SET", Key: "b", Value: "2", ClientID: "c", SeqNum: 9})
	snap := s.Snapshot()

	restored := NewStore()
	restored.Restore(snap)

	if v, ok := restored.Get("a"); !ok || v != "1" {
		t.Fatalf("restored a = (%q,%v), want 1", v, ok)
	}
	if v, ok := restored.Get("b"); !ok || v != "2" {
		t.Fatalf("restored b = (%q,%v), want 2", v, ok)
	}
	// Client session survives the snapshot, so a replayed write is still deduped.
	dup := apply(restored, Command{Op: "SET", Key: "b", Value: "OVERWRITE", ClientID: "c", SeqNum: 9})
	if dup.Value == "OVERWRITE" {
		t.Fatal("dedup state not restored: duplicate SeqNum re-applied after restore")
	}
	if v, _ := restored.Get("b"); v != "2" {
		t.Fatalf("b mutated by deduped replay: %q", v)
	}
}
