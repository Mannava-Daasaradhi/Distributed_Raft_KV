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

	// StorageDir, if set, enables disk persistence of Figure-2 persistent state
	// (currentTerm/votedFor/log/snapshot) under that directory. Empty = in-memory.
	StorageDir string
	// SnapshotThreshold is how many applied entries past the last snapshot trigger
	// a new snapshot + log compaction (§7). 0 → default.
	SnapshotThreshold int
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
	if c.SnapshotThreshold == 0 {
		c.SnapshotThreshold = 10000
	}
}

// Node is one Raft server. All fields are guarded by mu unless noted.
type Node struct {
	mu sync.Mutex

	id    int
	peers []Peer

	// ── Persistent state (Figure 2) ──
	// Persisted to disk via n.persist() on every change when a persister is set
	// (Config.StorageDir), so a crashed node recovers its term/vote/log. §5.3.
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

	// ── Snapshot (last bytes installed/sent) ──
	snapshot []byte

	// ── Wiring ──
	sm        StateMachine
	transport *Transport
	applyCh   chan ApplyResult

	// ── Timing ──
	cfg           Config
	lastHeard     time.Time     // last time we heard from a valid leader / granted a vote
	lastHeartbeat time.Time     // last time we (as leader) broadcast heartbeats
	electionWait  time.Duration // current randomized election timeout

	// ── Durability ──
	persister         *Persister // nil = in-memory only
	snapshotThreshold int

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
	n.snapshotThreshold = cfg.SnapshotThreshold

	// Durability: open the persister and recover any prior state (§5.3). On a
	// fresh start Load returns ok=false and we keep the zero-value defaults.
	if cfg.StorageDir != "" {
		if ps, err := NewPersister(cfg.StorageDir, cfg.ID); err == nil {
			n.persister = ps
			if st, ok, _ := ps.Load(); ok {
				n.recover(st)
			}
		}
	}

	n.resetElectionTimer()
	return n
}

// recover loads persisted state into the node. Caller is single-threaded (NewNode).
func (n *Node) recover(st persistState) {
	n.currentTerm = st.CurrentTerm
	n.votedFor = st.VotedFor
	if len(st.Entries) > 0 {
		n.log.entries = st.Entries
		n.log.lastIncludedIndex = st.LastIncludedIndex
		n.log.lastIncludedTerm = st.LastIncludedTerm
	}
	if len(st.Snapshot) > 0 {
		n.snapshot = st.Snapshot
		n.sm.Restore(st.Snapshot)
	}
	// Everything through the snapshot is durably applied; volatile pointers start there.
	n.commitIndex = st.LastIncludedIndex
	n.lastApplied = st.LastIncludedIndex
}

// persist writes Figure-2 persistent state to disk. No-op without a persister.
// Caller holds n.mu. Call it after every change to currentTerm/votedFor/log/snapshot.
func (n *Node) persist() {
	if n.persister == nil {
		return
	}
	_ = n.persister.Save(persistState{
		CurrentTerm:       n.currentTerm,
		VotedFor:          n.votedFor,
		Entries:           n.log.entries,
		LastIncludedIndex: n.log.lastIncludedIndex,
		LastIncludedTerm:  n.log.lastIncludedTerm,
		Snapshot:          n.snapshot,
	})
}

// maybeSnapshot compacts the log once enough entries have been applied (§7).
// Caller holds n.mu.
func (n *Node) maybeSnapshot() {
	if n.snapshotThreshold <= 0 {
		return
	}
	if n.lastApplied-n.log.lastIncludedIndex < n.snapshotThreshold {
		return
	}
	term, ok := n.log.TermAt(n.lastApplied)
	if !ok {
		return
	}
	n.snapshot = n.sm.Snapshot()
	n.log.compactTo(n.lastApplied, term)
	n.persist()
}

// Start launches the background goroutines. (Provided plumbing.)
func (n *Node) Start() {
	go n.runElectionLoop()
	go n.runApplyLoop()
}

// Stop halts background goroutines.
func (n *Node) Stop() { close(n.stopCh) }

// resetElectionTimer picks a fresh randomized timeout and marks "just heard".
// Call it whenever you grant a vote or accept a leader's AppendEntries.
func (n *Node) resetElectionTimer() {
	span := n.cfg.ElectionMax - n.cfg.ElectionMin
	n.electionWait = n.cfg.ElectionMin + time.Duration(rand.Int63n(int64(span)))
	n.lastHeard = time.Now()
}

// majority is the number of votes/replicas needed for a decision: ⌊N/2⌋+1.
func (n *Node) majority() int { return (len(n.peers)+1)/2 + 1 }

// becomeFollower steps down to follower at a (strictly higher) term and clears
// our vote so we can vote again this new term. Caller holds n.mu. paper §5.1.
func (n *Node) becomeFollower(term int) {
	n.currentTerm = term
	n.role = Follower
	n.votedFor = -1
}

// becomeLeaderLocked transitions a winning candidate to leader and (re)initializes
// the per-peer replication indices. Caller holds n.mu. Figure 2 "Rules for
// Servers: Candidates" → on majority, become leader; reinit nextIndex/matchIndex.
func (n *Node) becomeLeaderLocked() {
	if n.role != Candidate {
		return
	}
	n.role = Leader
	n.leaderID = n.id
	last := n.log.LastIndex()
	n.nextIndex = make(map[int]int, len(n.peers))
	n.matchIndex = make(map[int]int, len(n.peers))
	for _, p := range n.peers {
		n.nextIndex[p.ID] = last + 1 // optimistic: assume follower is caught up
		n.matchIndex[p.ID] = 0       // pessimistic: prove replication
	}
	n.lastHeartbeat = time.Time{} // force an immediate heartbeat on next tick
}

// runElectionLoop ticks and triggers an election when the timeout lapses, and
// sends heartbeats while leader. (Provided scheduler — the actions it calls are
// the cores.)
func (n *Node) runElectionLoop() {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-n.stopCh:
			return
		case <-ticker.C:
			n.mu.Lock()
			role := n.role
			elapsed := time.Since(n.lastHeard)
			wait := n.electionWait
			n.mu.Unlock()
			if role == Leader {
				n.sendHeartbeats()
			} else if elapsed >= wait {
				n.startElection()
			}
		}
	}
}

// runApplyLoop drains committed-but-unapplied entries into the state machine and
// publishes results. (Provided — it runs the rule; commitIndex advancement feeds it.)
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
					continue // compacted into snapshot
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
			n.maybeSnapshot()
			n.mu.Unlock()
		}
	}
}

// ApplyCh exposes committed results to the HTTP layer.
func (n *Node) ApplyCh() <-chan ApplyResult { return n.applyCh }

// ─────────────────────────────────────────────────────────────────────────────
// THE CORES (were TODO). Implemented from Figure 2 + §5. Each block names the
// paper rule it encodes. Study these, then rewrite them cold for retention.
// ─────────────────────────────────────────────────────────────────────────────

// startElection runs the candidate path: §5.2 + Figure 2 "Candidates".
func (n *Node) startElection() {
	n.mu.Lock()
	if n.role == Leader {
		n.mu.Unlock()
		return
	}
	// Become candidate: bump term, vote for self, reset the timer (§5.2).
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.id
	n.leaderID = -1
	n.resetElectionTimer()
	n.persist() // term++ and self-vote are persistent state (§5.3)

	term := n.currentTerm
	lastIdx := n.log.LastIndex()
	lastTerm := n.log.LastTerm()
	peers := n.peers
	majority := n.majority()
	votes := 1 // our own vote

	// Single-node cluster: self vote is already a majority.
	if votes >= majority {
		n.becomeLeaderLocked()
		n.mu.Unlock()
		return
	}
	n.mu.Unlock()

	// Fan out RequestVote in parallel. Each reply handler holds n.mu for its
	// whole body, so `votes` and role transitions are serialized — no extra lock.
	for _, p := range peers {
		go func(p Peer) {
			args := &RequestVoteArgs{
				Term: term, CandidateID: n.id,
				LastLogIndex: lastIdx, LastLogTerm: lastTerm,
			}
			reply := &RequestVoteReply{}
			if err := n.transport.SendRequestVote(p.Addr, args, reply); err != nil {
				return // peer down / network error — just don't get this vote
			}
			n.mu.Lock()
			defer n.mu.Unlock()
			// Drop stale replies: we've moved on or are no longer campaigning.
			if n.currentTerm != term || n.role != Candidate {
				return
			}
			if reply.Term > n.currentTerm {
				n.becomeFollower(reply.Term) // someone is ahead; step down (§5.1)
				n.persist()
				return
			}
			if reply.VoteGranted {
				votes++
				if votes >= majority {
					n.becomeLeaderLocked()
				}
			}
		}(p)
	}
}

// sendHeartbeats: as leader, replicate to every peer. Paced to HeartbeatInterval
// even though the scheduler ticks faster. Figure 2 "Leaders".
func (n *Node) sendHeartbeats() {
	n.mu.Lock()
	if n.role != Leader {
		n.mu.Unlock()
		return
	}
	if time.Since(n.lastHeartbeat) < n.cfg.HeartbeatInterval {
		n.mu.Unlock()
		return
	}
	n.lastHeartbeat = time.Now()
	term := n.currentTerm
	peers := n.peers
	n.mu.Unlock()

	for _, p := range peers {
		go n.replicateTo(p, term)
	}
}

// replicateTo sends one AppendEntries (or InstallSnapshot) to a peer and
// processes the reply: advance match/next on success, back up on failure.
// §5.3 (replication, fast backup) + §7 (snapshot when follower lags behind ours).
func (n *Node) replicateTo(p Peer, term int) {
	n.mu.Lock()
	if n.role != Leader || n.currentTerm != term {
		n.mu.Unlock()
		return
	}
	ni := n.nextIndex[p.ID]

	// Follower needs entries we've already compacted → send the snapshot (§7).
	if ni <= n.log.lastIncludedIndex {
		args := &InstallSnapshotArgs{
			Term: term, LeaderID: n.id,
			LastIncludedIndex: n.log.lastIncludedIndex,
			LastIncludedTerm:  n.log.lastIncludedTerm,
			Data:              n.snapshotBytes(),
		}
		n.mu.Unlock()
		reply := &InstallSnapshotReply{}
		if err := n.transport.SendInstallSnapshot(p.Addr, args, reply); err != nil {
			return
		}
		n.mu.Lock()
		defer n.mu.Unlock()
		if n.currentTerm != term || n.role != Leader {
			return
		}
		if reply.Term > n.currentTerm {
			n.becomeFollower(reply.Term)
			n.persist()
			return
		}
		n.matchIndex[p.ID] = args.LastIncludedIndex
		n.nextIndex[p.ID] = args.LastIncludedIndex + 1
		return
	}

	prevIndex := ni - 1
	prevTerm, _ := n.log.TermAt(prevIndex)
	entries := n.log.Slice(ni) // copy; safe to use after unlock
	args := &AppendEntriesArgs{
		Term: term, LeaderID: n.id,
		PrevLogIndex: prevIndex, PrevLogTerm: prevTerm,
		Entries: entries, LeaderCommit: n.commitIndex,
	}
	n.mu.Unlock()

	reply := &AppendEntriesReply{}
	if err := n.transport.SendAppendEntries(p.Addr, args, reply); err != nil {
		return
	}

	n.mu.Lock()
	defer n.mu.Unlock()
	if n.currentTerm != term || n.role != Leader {
		return
	}
	if reply.Term > n.currentTerm {
		n.becomeFollower(reply.Term)
		n.persist()
		return
	}
	if reply.Success {
		// Advance using what WE sent, not the live log (which may have grown).
		match := prevIndex + len(entries)
		if match > n.matchIndex[p.ID] {
			n.matchIndex[p.ID] = match
		}
		n.nextIndex[p.ID] = n.matchIndex[p.ID] + 1
		n.advanceCommitIndex()
		return
	}
	// Failure: back up nextIndex using the follower's conflict hint (§5.3 fast
	// backup — skips a whole conflicting term per round-trip instead of one index).
	switch {
	case reply.ConflictTerm > 0:
		// Do we have any entry with ConflictTerm? If so, retry just past it.
		next := reply.ConflictIndex
		for i := n.log.LastIndex(); i > n.log.lastIncludedIndex; i-- {
			if t, ok := n.log.TermAt(i); ok && t == reply.ConflictTerm {
				next = i + 1
				break
			}
		}
		n.nextIndex[p.ID] = max(1, next)
	case reply.ConflictIndex > 0:
		n.nextIndex[p.ID] = max(1, reply.ConflictIndex)
	default:
		if n.nextIndex[p.ID] > 1 {
			n.nextIndex[p.ID]--
		}
	}
}

// advanceCommitIndex moves commitIndex to the highest N replicated on a majority
// whose entry is from the CURRENT term. Caller holds n.mu. §5.3 + §5.4.2.
func (n *Node) advanceCommitIndex() {
	if n.role != Leader {
		return
	}
	for idx := n.log.LastIndex(); idx > n.commitIndex; idx-- {
		t, ok := n.log.TermAt(idx)
		if !ok || t != n.currentTerm {
			// §5.4.2: a leader only commits entries from its own term directly;
			// older entries get committed transitively once a current-term entry
			// above them commits. Skipping this is the Figure-8 safety bug.
			continue
		}
		count := 1 // self
		for _, p := range n.peers {
			if n.matchIndex[p.ID] >= idx {
				count++
			}
		}
		if count >= n.majority() {
			n.commitIndex = idx
			return
		}
	}
}

// HandleRequestVote is the RequestVote RPC receiver. §5.2 / §5.4.1 + Figure 2.
func (n *Node) HandleRequestVote(args *RequestVoteArgs, reply *RequestVoteReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	dirty := false
	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term) // newer term seen — adopt it, clear our vote
		dirty = true
	}
	reply.Term = n.currentTerm
	reply.VoteGranted = false
	if args.Term < n.currentTerm {
		return // stale candidate
	}

	// "At least as up-to-date" (§5.4.1): compare last log term, then index.
	lastIdx := n.log.LastIndex()
	lastTerm := n.log.LastTerm()
	upToDate := args.LastLogTerm > lastTerm ||
		(args.LastLogTerm == lastTerm && args.LastLogIndex >= lastIdx)

	if (n.votedFor == -1 || n.votedFor == args.CandidateID) && upToDate {
		n.votedFor = args.CandidateID
		reply.VoteGranted = true
		n.resetElectionTimer() // granting a vote counts as "heard from" the cluster
		dirty = true
	}
	if dirty {
		n.persist()
	}
}

// HandleAppendEntries is the AppendEntries RPC receiver (heartbeat + replication).
// §5.3 + Figure 2 receiver rules.
func (n *Node) HandleAppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
		n.persist() // persist the term/vote change even if the log check below fails
	}
	reply.Term = n.currentTerm
	reply.Success = false
	reply.ConflictIndex = 0
	reply.ConflictTerm = 0
	if args.Term < n.currentTerm {
		return // rule 1: stale leader
	}

	// Valid current-term leader: (re)assert follower, record leader, reset timer.
	// A candidate at this term steps down here (§5.2).
	n.role = Follower
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	// Consistency check (rule 2) + fast-backup hints for the leader.
	if args.PrevLogIndex > n.log.LastIndex() {
		reply.ConflictIndex = n.log.LastIndex() + 1 // we're simply too short
		return
	}
	if t, ok := n.log.TermAt(args.PrevLogIndex); !ok || t != args.PrevLogTerm {
		if ok {
			reply.ConflictTerm = t
			// Walk back to the first index of this conflicting term.
			first := args.PrevLogIndex
			for i := args.PrevLogIndex; i > n.log.lastIncludedIndex; i-- {
				if tt, _ := n.log.TermAt(i); tt == t {
					first = i
				} else {
					break
				}
			}
			reply.ConflictIndex = first
		} else {
			reply.ConflictIndex = n.log.LastIndex() + 1
		}
		return
	}

	// Rules 3–4: truncate at first real conflict, append the rest.
	if !n.log.appendFromLeader(args.PrevLogIndex, args.PrevLogTerm, args.Entries) {
		return
	}
	reply.Success = true
	if len(args.Entries) > 0 {
		n.persist() // log changed; heartbeats (empty) don't touch disk
	}

	// Rule 5: advance commit to min(leaderCommit, index of last new entry).
	if args.LeaderCommit > n.commitIndex {
		lastNew := args.PrevLogIndex + len(args.Entries)
		n.commitIndex = min(args.LeaderCommit, lastNew)
	}
}

// HandleInstallSnapshot is the InstallSnapshot RPC receiver. §7 / Figure 13.
func (n *Node) HandleInstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) {
	n.mu.Lock()
	defer n.mu.Unlock()

	if args.Term > n.currentTerm {
		n.becomeFollower(args.Term)
		n.persist()
	}
	reply.Term = n.currentTerm
	if args.Term < n.currentTerm {
		return // stale leader
	}
	n.role = Follower
	n.leaderID = args.LeaderID
	n.resetElectionTimer()

	if args.LastIncludedIndex <= n.log.lastIncludedIndex {
		return // already have this (or newer) snapshot
	}

	// Install: hand the bytes to the state machine, compact the log, fast-forward
	// commit/apply pointers so we don't re-apply compacted commands.
	n.sm.Restore(args.Data)
	n.snapshot = args.Data
	n.log.compactTo(args.LastIncludedIndex, args.LastIncludedTerm)
	if args.LastIncludedIndex > n.commitIndex {
		n.commitIndex = args.LastIncludedIndex
	}
	if args.LastIncludedIndex > n.lastApplied {
		n.lastApplied = args.LastIncludedIndex
	}
	n.persist() // snapshot + compacted log are persistent state
}

// Propose submits a client command. Leader appends locally and returns its
// index/term; replication happens on the next heartbeat. Figure 2 "Leaders".
func (n *Node) Propose(command []byte) (index int, term int, isLeader bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.role != Leader {
		return 0, n.currentTerm, false
	}
	idx := n.log.AppendLocal(n.currentTerm, command)
	n.persist() // new log entry is persistent state
	// In a single-node cluster this is already committable; in a multi-node one
	// it's a no-op until peers ack. Either way, never block the caller here.
	n.advanceCommitIndex()
	return idx, n.currentTerm, true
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

// snapshotBytes returns the current snapshot, lazily materializing one from the
// state machine if we haven't stored any yet. Caller holds n.mu.
func (n *Node) snapshotBytes() []byte {
	if n.snapshot == nil {
		n.snapshot = n.sm.Snapshot()
	}
	return n.snapshot
}
