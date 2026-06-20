package raft

import "fmt"

// Role is a server's current role in the Raft protocol (paper §5.1).
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "FOLLOWER"
	case Candidate:
		return "CANDIDATE"
	case Leader:
		return "LEADER"
	default:
		return fmt.Sprintf("Role(%d)", int(r))
	}
}

// Entry is a single replicated log entry (Figure 2: "log[]").
// Command is an opaque, serialized state-machine command (see internal/kv).
type Entry struct {
	Term    int
	Index   int
	Command []byte
}

// ── RPC payloads (Figure 2 and Figure 13) ────────────────────────────────────
// These structs are mechanical and fully provided; you implement the *handlers*
// that act on them in node.go.

// RequestVote RPC (Figure 2).
type RequestVoteArgs struct {
	Term         int
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int
}

type RequestVoteReply struct {
	Term        int
	VoteGranted bool
}

// AppendEntries RPC (Figure 2). Entries is empty for heartbeats.
// ConflictIndex/ConflictTerm are the fast-backup optimization (paper §5.3,
// described in the 6.5840 lectures) — not strictly required but you'll want it.
type AppendEntriesArgs struct {
	Term         int
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []Entry
	LeaderCommit int
}

type AppendEntriesReply struct {
	Term          int
	Success       bool
	ConflictIndex int
	ConflictTerm  int
}

// InstallSnapshot RPC (Figure 13). This scaffold sends the snapshot in one
// shot (no chunking) — fine for a KV store of this size.
type InstallSnapshotArgs struct {
	Term              int
	LeaderID          int
	LastIncludedIndex int
	LastIncludedTerm  int
	Data              []byte
}

type InstallSnapshotReply struct {
	Term int
}

// Peer identifies another node in the cluster.
type Peer struct {
	ID   int
	Addr string // host:port of that node's Raft RPC listener
}
