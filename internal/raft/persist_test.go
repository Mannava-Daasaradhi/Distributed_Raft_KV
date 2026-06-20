package raft

import (
	"testing"
	"time"

	"github.com/Mannava-Daasaradhi/Distributed_Raft_KV/internal/kv"
)

func TestPersister_RoundTrip(t *testing.T) {
	dir := t.TempDir()
	p, err := NewPersister(dir, 7)
	if err != nil {
		t.Fatal(err)
	}
	want := persistState{
		CurrentTerm:       4,
		VotedFor:          2,
		Entries:           []Entry{{Term: 0, Index: 0}, {Term: 1, Index: 1, Command: []byte("a")}},
		LastIncludedIndex: 0,
		Snapshot:          []byte(`{"k":"v"}`),
	}
	if err := p.Save(want); err != nil {
		t.Fatal(err)
	}
	got, ok, err := p.Load()
	if err != nil || !ok {
		t.Fatalf("load: ok=%v err=%v", ok, err)
	}
	if got.CurrentTerm != want.CurrentTerm || got.VotedFor != want.VotedFor ||
		len(got.Entries) != len(want.Entries) || string(got.Snapshot) != string(want.Snapshot) {
		t.Fatalf("round-trip mismatch:\n got=%+v\nwant=%+v", got, want)
	}
}

func TestPersister_LoadMissingIsFreshStart(t *testing.T) {
	p, _ := NewPersister(t.TempDir(), 1)
	if _, ok, err := p.Load(); ok || err != nil {
		t.Fatalf("fresh start should be ok=false err=nil, got ok=%v err=%v", ok, err)
	}
}

// A node that crashes and restarts must recover its term, vote, and log from
// disk (Figure 2 "persistent state"). We drive a single node to leader, commit
// a write, stop it, then build a fresh node over the SAME dir and assert it
// comes back with the term and log intact — before it even starts running.
func TestNode_RecoversRaftStateAfterRestart(t *testing.T) {
	dir := t.TempDir()
	cfg := Config{ID: 0, StorageDir: dir}

	store := kv.NewStore()
	n1 := NewNode(cfg, store, NewTransport())
	n1.Start()

	// Single node => self-vote is a majority => it becomes leader fast.
	if !waitCond(2*time.Second, func() bool { return n1.GetStatus().Role == "LEADER" }) {
		t.Fatal("single node never became leader")
	}
	if _, _, ok := n1.Propose(kv.EncodeCommand(kv.Command{Op: "SET", Key: "k", Value: "v"})); !ok {
		t.Fatal("propose failed on leader")
	}
	if !waitCond(time.Second, func() bool { return n1.GetStatus().LogEntries >= 1 }) {
		t.Fatal("log entry not recorded")
	}
	savedTerm := n1.GetStatus().Term
	n1.Stop()

	// "Restart": brand-new node + fresh store, same dir.
	n2 := NewNode(cfg, kv.NewStore(), NewTransport())
	st := n2.GetStatus() // do not Start(): we check recovered state directly
	if st.Term < savedTerm {
		t.Fatalf("recovered term %d < saved %d", st.Term, savedTerm)
	}
	if st.LogEntries < 1 {
		t.Fatalf("recovered log has %d entries, want >= 1", st.LogEntries)
	}
}

func waitCond(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(15 * time.Millisecond)
	}
	return false
}
