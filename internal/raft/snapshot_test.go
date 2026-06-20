package raft

import (
	"fmt"
	"testing"
	"time"

	"github.com/Mannava-Daasaradhi/Distributed_Raft_KV/internal/kv"
)

func (n *Node) snapshotIndex() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.log.lastIncludedIndex
}

// Once enough entries are applied, the node should snapshot and compact its log
// (§7), advancing lastIncludedIndex past 0.
func TestSnapshot_TriggersCompaction(t *testing.T) {
	store := kv.NewStore()
	n := NewNode(Config{ID: 0, SnapshotThreshold: 5}, store, NewTransport())
	n.Start()
	defer n.Stop()

	if !waitCond(2*time.Second, func() bool { return n.GetStatus().Role == "LEADER" }) {
		t.Fatal("single node never became leader")
	}
	for i := 0; i < 12; i++ {
		cmd := kv.Command{Op: "SET", Key: fmt.Sprintf("k%d", i), Value: "v"}
		if _, _, ok := n.Propose(kv.EncodeCommand(cmd)); !ok {
			t.Fatalf("propose %d failed", i)
		}
	}
	if !waitCond(2*time.Second, func() bool { return n.snapshotIndex() >= 5 }) {
		t.Fatalf("log never compacted: lastIncludedIndex=%d (want >= 5)", n.snapshotIndex())
	}
}

// The InstallSnapshot receiver must restore the state machine and compact the
// log to the snapshot point (§7 / Figure 13).
func TestInstallSnapshot_ReceiverRestoresState(t *testing.T) {
	// Build a snapshot from a source store holding x=1.
	src := kv.NewStore()
	src.Apply(kv.EncodeCommand(kv.Command{Op: "SET", Key: "x", Value: "1"}))
	snap := src.Snapshot()

	dst := kv.NewStore()
	n := NewNode(Config{ID: 0}, dst, NewTransport())

	args := &InstallSnapshotArgs{
		Term: 1, LeaderID: 1,
		LastIncludedIndex: 5, LastIncludedTerm: 1,
		Data: snap,
	}
	reply := &InstallSnapshotReply{}
	n.HandleInstallSnapshot(args, reply)

	if v, ok := dst.Get("x"); !ok || v != "1" {
		t.Fatalf("state machine not restored from snapshot: got (%q,%v)", v, ok)
	}
	if got := n.snapshotIndex(); got != 5 {
		t.Fatalf("log not compacted to snapshot: lastIncludedIndex=%d, want 5", got)
	}
	if st := n.GetStatus(); st.CommitIndex < 5 {
		t.Fatalf("commitIndex=%d, want >= 5 after snapshot", st.CommitIndex)
	}
}
