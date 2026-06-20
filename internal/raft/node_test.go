package raft

import (
	"net"
	"testing"
	"time"

	"raftkv/internal/kv"
)

// ─────────────────────────────────────────────────────────────────────────────
// These tests are your spec. They FAIL until you implement the cores in node.go
// and log.go — that is the point. Run `go test ./internal/raft -run Election -v`
// and make them green one at a time. Order to tackle them:
//   1. TestRaftLog_AppendFromLeader  (pure, no networking — start here)
//   2. TestSingleNodeElectsSelf
//   3. TestClusterElectsExactlyOneLeader
// ─────────────────────────────────────────────────────────────────────────────

// testCluster wires up n real nodes over loopback with ephemeral ports.
type testCluster struct {
	nodes  []*Node
	stores []*kv.Store
	lns    []net.Listener
}

func newTestCluster(t *testing.T, n int) *testCluster {
	t.Helper()
	lns := make([]net.Listener, n)
	addrs := make([]string, n)
	for i := 0; i < n; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("listen: %v", err)
		}
		lns[i] = ln
		addrs[i] = ln.Addr().String()
	}

	tc := &testCluster{lns: lns}
	for i := 0; i < n; i++ {
		var peers []Peer
		for j := 0; j < n; j++ {
			if j != i {
				peers = append(peers, Peer{ID: j, Addr: addrs[j]})
			}
		}
		store := kv.NewStore()
		tr := NewTransport()
		node := NewNode(Config{ID: i, Peers: peers}, store, tr)
		go tr.ServeListener(lns[i], node) //nolint:errcheck
		node.Start()
		tc.nodes = append(tc.nodes, node)
		tc.stores = append(tc.stores, store)
	}
	t.Cleanup(tc.stop)
	return tc
}

func (tc *testCluster) stop() {
	for _, n := range tc.nodes {
		n.Stop()
	}
	for _, ln := range tc.lns {
		ln.Close()
	}
}

// leaders returns the ids of all nodes currently claiming to be leader.
func (tc *testCluster) leaders() []int {
	var ids []int
	for _, n := range tc.nodes {
		if n.GetStatus().Role == "LEADER" {
			ids = append(ids, n.id)
		}
	}
	return ids
}

// waitForOneLeader polls until exactly one leader exists or the deadline passes.
func (tc *testCluster) waitForOneLeader(timeout time.Duration) (int, bool) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if l := tc.leaders(); len(l) == 1 {
			return l[0], true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return -1, false
}

func TestSingleNodeElectsSelf(t *testing.T) {
	tc := newTestCluster(t, 1)
	if _, ok := tc.waitForOneLeader(2 * time.Second); !ok {
		t.Fatalf("single node never became leader — implement startElection() (paper §5.2)")
	}
}

func TestClusterElectsExactlyOneLeader(t *testing.T) {
	tc := newTestCluster(t, 3)
	leader, ok := tc.waitForOneLeader(3 * time.Second)
	if !ok {
		t.Fatalf("no single leader elected — implement RequestVote send/receive + vote counting")
	}
	// Election Safety (paper §5.2): at most one leader per term. Give it a beat
	// and confirm it didn't split-brain.
	time.Sleep(300 * time.Millisecond)
	if l := tc.leaders(); len(l) != 1 {
		t.Fatalf("Election Safety violated: leaders=%v (want exactly 1, was node %d)", l, leader)
	}
}

func TestRaftLog_AppendFromLeader(t *testing.T) {
	mk := func(term, idx int) Entry { return Entry{Term: term, Index: idx, Command: []byte("x")} }

	t.Run("rejects when prev index/term mismatch", func(t *testing.T) {
		l := NewRaftLog()
		// Empty log (only sentinel at 0). prevLogIndex=5 cannot match.
		if ok := l.appendFromLeader(5, 3, []Entry{mk(3, 6)}); ok {
			t.Fatal("expected reject when prevLogIndex absent (Figure 2, AppendEntries rule 2)")
		}
	})

	t.Run("appends new entries after matching prev", func(t *testing.T) {
		l := NewRaftLog()
		if ok := l.appendFromLeader(0, 0, []Entry{mk(1, 1), mk(1, 2)}); !ok {
			t.Fatal("expected accept appending after the sentinel")
		}
		if got := l.LastIndex(); got != 2 {
			t.Fatalf("LastIndex=%d, want 2", got)
		}
	})

	t.Run("truncates only at first real conflict, never clobbers a prefix", func(t *testing.T) {
		l := NewRaftLog()
		l.appendFromLeader(0, 0, []Entry{mk(1, 1), mk(1, 2), mk(1, 3)})
		// A duplicate/stale AppendEntries that re-sends entry 2 with the SAME
		// term must NOT delete entry 3 (README §9 classic bug).
		l.appendFromLeader(1, 1, []Entry{mk(1, 2)})
		if got := l.LastIndex(); got != 3 {
			t.Fatalf("LastIndex=%d after idempotent re-append, want 3 (do not truncate matching entries)", got)
		}
	})
}
