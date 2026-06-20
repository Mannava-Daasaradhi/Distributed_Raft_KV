package raft

import (
	"testing"
	"time"

	"raftkv/internal/kv"
)

// The capstone. This is the project's Definition of Done expressed as a test:
// kill the leader, a new one must appear in < 2s, and committed data survives.
// It exercises election + replication + apply end to end, so make the unit
// tests green first.

func (tc *testCluster) leaderNode() *Node {
	for _, n := range tc.nodes {
		if n.GetStatus().Role == "LEADER" {
			return n
		}
	}
	return nil
}

// kill stops a node, closes its listener, and removes it from the cluster view.
func (tc *testCluster) kill(id int) {
	for i, n := range tc.nodes {
		if n.id == id {
			n.Stop()
			tc.lns[i].Close()
			tc.nodes = append(tc.nodes[:i], tc.nodes[i+1:]...)
			tc.lns = append(tc.lns[:i], tc.lns[i+1:]...)
			tc.stores = append(tc.stores[:i], tc.stores[i+1:]...)
			return
		}
	}
}

func (tc *testCluster) countWithKey(key, want string) int {
	c := 0
	for _, s := range tc.stores {
		if v, ok := s.Get(key); ok && v == want {
			c++
		}
	}
	return c
}

func waitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return true
		}
		time.Sleep(20 * time.Millisecond)
	}
	return false
}

func TestChaos_LeaderFailoverPreservesData(t *testing.T) {
	tc := newTestCluster(t, 5)

	leaderID, ok := tc.waitForOneLeader(3 * time.Second)
	if !ok {
		t.Fatal("no initial leader — get election working first")
	}

	// Commit a write through the leader and wait for it to apply on a majority.
	leader := tc.leaderNode()
	if leader == nil {
		t.Fatal("leader vanished between election and propose")
	}
	cmd := kv.Command{Op: "SET", Key: "hello", Value: "world", ClientID: "chaos", SeqNum: 1}
	if _, _, isLeader := leader.Propose(kv.EncodeCommand(cmd)); !isLeader {
		t.Fatal("Propose said not-leader on the leader — implement Propose()")
	}
	if !waitUntil(3*time.Second, func() bool { return tc.countWithKey("hello", "world") >= 3 }) {
		t.Fatal("write never replicated+applied to a majority — implement replication + apply")
	}

	// Kill the leader and time the failover.
	tc.kill(leaderID)
	start := time.Now()
	if _, ok := tc.waitForOneLeader(2 * time.Second); !ok {
		t.Fatalf("no new leader within 2s of killing leader %d (Done_When violated)", leaderID)
	}
	t.Logf("failover took %v", time.Since(start))

	// Data survived the failover.
	if tc.countWithKey("hello", "world") == 0 {
		t.Fatal("committed key lost after failover — Leader Completeness / commit rules are wrong")
	}
}
