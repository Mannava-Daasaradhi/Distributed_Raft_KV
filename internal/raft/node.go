package raft

import (
	"math/rand"
	"sync"
	"time"
)

// StateMachine is the application driven by committed log entries (the KV store).
type StateMachine interface {
	// Apply executes one committed command and returns an opaque result.
	Apply(command []byte) []byte
	// Snapshot returns a serialized copy of the full state.
	Snapshot() []byte
	// Restore replaces state from a snapshot produced by Snapshot.
	Restore(snapshot []byte)
}

// ApplyResult is published on applyCh after a command is applied, so the HTTP
// layer can unblock the waiting client (used for linearizable writes).
type ApplyResult struct {
	Index  int
	Term   int
	Result []byte
}

// Config bundles a node's identity and tunables.
type Config struct {
	ID    int
	Peers []Peer // does NOT include self
	// Timeouts. Election timeout is randomized in [Min,Max) per §5.2.
	HeartbeatInterval time.Duration
	ElectionMin       time.Duration
	ElectionMax       time.Duration
}

// DefaultTimeouts: heartbeat 50ms, election 150–300ms (paper's suggested band).
func DefaultTimeouts(c *Config) {
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = 50 * time.Millisecond
	}
	if c.ElectionMin == 0 {
		c.ElectionMin = 150 * time.Millisecond
	}
	if c.ElectionMax == 0 {
		c.ElectionMax = 300 * time.Millisecond
	}
}

// Node is one Raft server. All fields are guarded by mu unless noted.
type Node struct {
	mu sync.Mutex

	id    int
	peers []Peer

	// ── Persistent state (Figure 2) — MUST be persisted before responding ──
	// TODO(you): wire persist()/readPersist() once the cores work (paper §5.3,
	// "persisted state"). For now state lives only in memory.
	currentTerm int
	votedFor    int // -1 == none
	log         *RaftLog

	// ── Volatile state (all servers) ──
	role        Role
	commitIndex int
	lastApplied int
	leaderID    int // best-known current leader, for client redirects (-1 if unknown)

	// ── Volatile state (leader; reinitialized after election) ──
	nextIndex  map[int]int
	matchIndex map[int]int

	// ── Wiring ──
	sm        StateMachine
	transport *Transport
	applyCh   chan ApplyResult

	// ── Timing ──
	cfg          Config
	lastHeard    time.Time     // last time we heard from a valid leader / granted a vote
	electionWait time.Duration // current randomized election timeout

	stopCh chan struct{}
}

// NewNode constructs a node. Call Start() to run it.
func NewNode(cfg Config, sm StateMachine, t *Transport) *Node {
	DefaultTimeouts(&cfg)
	n := &Node{
		id:          cfg.ID,
		peers:       cfg.Peers,
		currentTerm: 0,
		votedFor:    -1,
		log:         NewRaftLog(),
		role:        Follower,
		leaderID:    -1,
		nextIndex:   make(map[int]int),
		matchIndex:  make(map[int]int),
		sm:          sm,
		transport:   t,
		applyCh:     make(chan ApplyResult, 256),
		cfg:         cfg,
		stopCh:      make(chan struct{}),
	}
	n.resetElectionTimer()
	return n
}

// Start launches the background goroutines. (Provided plumbing.)
func (n *Node) Start() {
	go n.runElectionLoop()
	go n.runApplyLoop()
}

// Stop halts background goroutines.
func (n *Node) Stop() { close(n.stopCh) }

// resetElectionTimer picks a fresh randomized timeout and marks "just heard".
// (Provided — call this whenever you grant a vote or accept a leader's AppendEntries.)
func (n *Node) resetElectionTimer() {
	span := n.cfg.ElectionMax - n.cfg.ElectionMin
	n.electionWait = n.cfg.ElectionMin + time.Duration(rand.Int63n(int64(span)))
	n.lastHeard = time.Now()
}

// runElectionLoop ticks and triggers an election when the timeout lapses, and
// sends heartbeats while leader. (Provided scheduler — the actions it calls are
// yours.)
func (n *Node) runElectionLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			switch n.role {
			case Leader:
				// Heartbeat cadence handled inside sendHeartbeats via its own
				// timer in a full impl; here we just nudge every tick.
				n.mu.Unlock()
				n.sendHeartbeats()
			default:
				if time.Since(n.lastHeard) >= n.electionWait {
					n.mu.Unlock()
					n.startElection()
				} else {
					n.mu.Unlock()
				}
			}
		}
	}
}

// runApplyLoop drains committed-but-unapplied entries into the state machine and
// publishes results. (Provided — it runs the rule; you decide when commitIndex
// advances, which is what feeds this.)
func (n *Node) runApplyLoop() {
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			for n.lastApplied < n.commitIndex {
				n.lastApplied++
				p := n.log.pos(n.lastApplied)
				if p < 1 || p >= len(n.log.entries) {
					// Entry compacted into snapshot; skip.
					continue
				}
				e := n.log.entries[p]
				n.mu.Unlock()
				res := n.sm.Apply(e.Command)
				select {
				case n.applyCh <- ApplyResult{Index: e.Index, Term: e.Term, Result: res}:
				default:
				}
				n.mu.Lock()
			}
			n.mu.Unlock()
		}
	}
}

// ApplyCh exposes committed results to the HTTP layer.
func (n *Node) ApplyCh() <-chan ApplyResult { return n.applyCh }

// ─────────────────────────────────────────────────────────────────────────────
// THE CORES — these are yours. Implement from the paper; diff against the
// README reference only after you have a working version. Each stub returns a
// safe default so the project compiles and the cluster runs (but won't elect a
// leader or replicate) until you fill them in.
// ─────────────────────────────────────────────────────────────────────────────

// startElection: become candidate, increment term, vote for self, reset timer,
// send RequestVote to all peers in parallel, and become leader on a majority.
// TODO(you): paper §5.2 + Figure 2 "Rules for Servers: Candidates".
func (n *Node) startElection() {
	// TODO(you): implement.
}

// sendHeartbeats / replicate: as leader, send AppendEntries (empty = heartbeat,
// else entries from nextIndex[peer]) to every peer; on success advance
// matchIndex/nextIndex, on failure back up nextIndex (use ConflictIndex/Term),
// then advance commitIndex.
// TODO(you): paper §5.3 + Figure 2 "Rules for Servers: Leaders".
func (n *Node) sendHeartbeats() {
	// TODO(you): implement.
}

// advanceCommitIndex: find the highest N such that a majority of matchIndex[i] >= N
// AND log[N].term == currentTerm, then set commitIndex = N.
// TODO(you): paper §5.3 & §5.4.2 (the current-term commit restriction is the
// subtle, must-have part — see README §9).
func (n *Node) advanceCommitIndex() {
	// TODO(you): implement.
}

// HandleRequestVote is the RequestVote RPC receiver.
// TODO(you): paper §5.2/§5.4.1 + Figure 2 receiver rules:
//   - reply false if term < currentTerm
//   - if votedFor is null or candidateId, and candidate's log is at least as
//     up-to-date as ours, grant vote (and reset election timer)
//   - step down if term > currentTerm
func (n *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply.Term = n.currentTerm
	reply.VoteGranted = false
	// TODO(you): implement the receiver rules above.
}

// HandleAppendEntries is the AppendEntries RPC receiver (heartbeat + replication).
// TODO(you): paper §5.3 + Figure 2 receiver rules. Use log.appendFromLeader for
// rules 2–4, then advance commitIndex = min(leaderCommit, index of last new entry).
// Reset the election timer whenever you accept a current-term leader.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply.Term = n.currentTerm
	reply.Success = false
	// TODO(you): implement the receiver rules above.
}

// HandleInstallSnapshot is the InstallSnapshot RPC receiver.
// TODO(you): paper §7 / Figure 13. Reject stale terms, install the snapshot into
// the state machine, compact the log (log.compactTo), and advance lastApplied.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	n.mu.Lock()
	defer n.mu.Unlock()
	reply.Term = n.currentTerm
	// TODO(you): implement.
}

// Propose submits a client command. If this node is the leader, append it and
// return (index, term, isLeader=true). Otherwise return isLeader=false so the
// caller can redirect to LeaderID().
// TODO(you): the leader half of Figure 2 "Rules for Servers: Leaders" (append
// to local log; replication happens in sendHeartbeats).
func (n *Node) Propose(command []byte) (index int, term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return 0, n.currentTerm, false
	}
	// TODO(you): append to log and return its index/term.
	return 0, n.currentTerm, false
}

// ─────────────────────────────────────────────────────────────────────────────
// Status helpers (provided) — used by /status and raftctl.
// ─────────────────────────────────────────────────────────────────────────────

// Status is a snapshot of node state for observability / the DoD checks.
type Status struct {
	ID          int
	Role        string
	Term        int
	LeaderID    int
	LogEntries  int
	CommitIndex int
	LastApplied int
}

func (n *Node) GetStatus() Status {
	n.mu.Lock()
	defer n.mu.Unlock()
	return Status{
		ID:          n.id,
		Role:        n.role.String(),
		Term:        n.currentTerm,
		LeaderID:    n.leaderID,
		LogEntries:  n.log.LastIndex(),
		CommitIndex: n.commitIndex,
		LastApplied: n.lastApplied,
	}
}

// LeaderID returns the best-known leader id (-1 if unknown). For client redirects.
func (n *Node) LeaderID() int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.leaderID
}
