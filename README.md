# P8 — Distributed Systems: Raft Consensus + KV Store

> **Domain:** Systems · **Year:** 1 · **Months:** 8–10 · **Daily Time Budget:** 1.5 hrs  
> **Legal Status:** ✅ Safe — no legal restrictions  
> **Stack:** Go or Python · gRPC · Docker · pytest-chaos  
> **Signal:** Google SRE, distributed systems engineering — shows you can implement, not just use, consensus

---

## 1. What This Project Is

A **from-scratch implementation of the Raft consensus algorithm** driving a distributed key-value store with linearizable reads, chaos testing, and a client library with automatic leader tracking.

You will implement every component of Raft as described in the original Ongaro & Ousterhout paper (2014), then build a production-quality KV store on top of it, then prove it is correct under node failures using chaos engineering.

The five components you will build:

1. **Raft Core** — leader election (RequestVote RPC), log replication (AppendEntries RPC), log compaction (InstallSnapshot RPC)
2. **Consistent Hashing** — virtual nodes, add/remove nodes with minimal rehashing
3. **Distributed KV Store** — GET/SET/DELETE with linearizable reads
4. **Chaos Engineering** — kill random nodes, partition network, verify correctness throughout
5. **Client Library** — automatic retry on leader change, request routing

**The exact claim you must demonstrate:**

```bash
# Start 5-node cluster
docker compose up

# Verify cluster is healthy
./kvctl cluster-info
# Node 1: LEADER  | Term: 1 | Log: 0 entries
# Node 2: FOLLOWER | Term: 1 | Log: 0 entries
# Node 3: FOLLOWER | Term: 1 | Log: 0 entries
# Node 4: FOLLOWER | Term: 1 | Log: 0 entries
# Node 5: FOLLOWER | Term: 1 | Log: 0 entries

# Set a key
./kvctl set mykey "hello world"
# OK (committed to log index 1, term 1)

# Kill the leader
docker kill raft-node-1

# Cluster elects new leader in < 2 seconds
sleep 2
./kvctl cluster-info
# Node 2: LEADER  | Term: 2 | Log: 1 entries  ← new leader
# Node 3: FOLLOWER | Term: 2 | Log: 1 entries
# Node 4: FOLLOWER | Term: 2 | Log: 1 entries
# Node 5: FOLLOWER | Term: 2 | Log: 1 entries

# Read is still consistent
./kvctl get mykey
# hello world                                   ← correct value preserved
```

---

## 2. Problem Statement

Every senior engineer at Google, Amazon, and Stripe has read about Raft. Almost none have implemented it. The gap between "I understand the algorithm" and "I have a passing test suite for leader election under network partitions" is where real distributed systems understanding lives.

Raft is hard to implement correctly because:
- Split votes require randomized election timeouts — the range matters enormously
- Log matching must hold under arbitrary leader crashes — an entry is committed only when a majority has it
- Network partitions create split-brain scenarios that are subtle to reason about
- Log compaction (snapshotting) requires careful coordination with ongoing replication

After this project, you can implement Raft in any language from memory, explain every correctness invariant, and debug distributed system issues by reading logs — because you have seen every failure mode yourself.

---

## 3. Deliverables

| # | Deliverable | Where |
|---|-------------|-------|
| 1 | Raft core: election + replication + compaction | `raft/` |
| 2 | gRPC service definitions | `proto/` |
| 3 | KV store state machine | `kv/` |
| 4 | Consistent hashing | `routing/` |
| 5 | Chaos test suite | `tests/chaos/` |
| 6 | Client library | `client/` |
| 7 | Docker Compose cluster | `docker-compose.yml` |
| 8 | `kvctl` CLI | `cmd/kvctl/` |
| 9 | Correctness test suite | `tests/correctness/` |

---

## 4. Repository Structure

```
raft-kv/
├── proto/
│   └── raft.proto           # gRPC service definitions
├── raft/
│   ├── __init__.py
│   ├── node.py              # RaftNode: main state machine
│   ├── log.py               # RaftLog: log entries, persistence
│   ├── rpc.py               # RequestVote, AppendEntries, InstallSnapshot
│   ├── election.py          # Leader election logic
│   ├── replication.py       # Log replication loop
│   └── snapshot.py          # Log compaction and snapshots
├── kv/
│   ├── __init__.py
│   ├── store.py             # KVStateMachine: apply log entries
│   └── server.py            # KV RPC server (GET/SET/DELETE)
├── routing/
│   ├── __init__.py
│   └── consistent_hash.py   # ConsistentHashRing
├── client/
│   ├── __init__.py
│   └── kv_client.py         # KVClient: auto-retry, leader tracking
├── tests/
│   ├── chaos/
│   │   ├── test_leader_failure.py
│   │   ├── test_network_partition.py
│   │   └── test_concurrent_writes.py
│   └── correctness/
│       ├── test_election.py
│       ├── test_replication.py
│       ├── test_log_matching.py
│       └── test_linearizability.py
├── cmd/
│   └── kvctl.py             # CLI tool
├── docker-compose.yml
├── Dockerfile
└── README.md
```

---

## 5. Raft Algorithm Reference

Before writing any code, you must understand these invariants. They are the specification your implementation must satisfy. Test each one explicitly.

**Election Safety:** At most one leader can be elected in any given term.

**Log Matching:** If two logs contain an entry with the same index and term, then the logs are identical in all entries up through that index.

**Leader Completeness:** If a log entry is committed in a given term, that entry will be present in the logs of all leaders for all higher-numbered terms.

**State Machine Safety:** If a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for that same index.

**Leader Append-Only:** A leader never overwrites or deletes entries in its log; it only appends new entries.

---

## 6. Step-by-Step Build Instructions

---

### Step 1 — Proto Definitions (Session 1, ~30 min)

**File:** `proto/raft.proto`

```protobuf
syntax = "proto3";
package raft;

option python_out = "generated";

// ── Raft consensus RPCs ────────────────────────────────────────────────────

message LogEntry {
  int64  index   = 1;   // 1-indexed position in log
  int64  term    = 2;   // term when entry was created
  bytes  command = 3;   // serialized KV command (JSON)
}

// RequestVote: sent by candidates to gather votes
message RequestVoteRequest {
  int64  term           = 1;   // candidate's term
  string candidate_id   = 2;   // candidate requesting vote
  int64  last_log_index = 3;   // index of candidate's last log entry
  int64  last_log_term  = 4;   // term of candidate's last log entry
}

message RequestVoteResponse {
  int64 term         = 1;   // current term (for candidate to update itself)
  bool  vote_granted = 2;
}

// AppendEntries: sent by leader to replicate entries + heartbeat
message AppendEntriesRequest {
  int64          term          = 1;
  string         leader_id     = 2;
  int64          prev_log_index = 3;  // index of log entry before new ones
  int64          prev_log_term  = 4;  // term of prev_log_index entry
  repeated LogEntry entries    = 5;   // empty for heartbeat
  int64          leader_commit = 6;   // leader's commit index
}

message AppendEntriesResponse {
  int64 term    = 1;
  bool  success = 2;
  // Optimization: include conflict info to speed up log backtracking
  int64 conflict_index = 3;   // first index of conflicting term
  int64 conflict_term  = 4;   // term of conflicting entry
}

// InstallSnapshot: sent by leader when follower is too far behind
message InstallSnapshotRequest {
  int64  term                = 1;
  string leader_id           = 2;
  int64  last_included_index = 3;   // snapshot covers log up to this index
  int64  last_included_term  = 4;
  bytes  data                = 5;   // serialized state machine snapshot
  int64  offset              = 6;   // chunk offset (for large snapshots)
  bool   done                = 7;   // last chunk?
}

message InstallSnapshotResponse {
  int64 term = 1;
}

// ── KV Store RPCs ──────────────────────────────────────────────────────────

message KVRequest {
  enum Op { GET = 0; SET = 1; DELETE = 2; }
  Op     op     = 1;
  string key    = 2;
  string value  = 3;   // only for SET
  string client_id = 4;  // for deduplication
  int64  seq_num   = 5;  // monotonically increasing per client
}

message KVResponse {
  bool   success  = 1;
  string value    = 2;   // for GET
  string error    = 3;   // "NOT_FOUND" | "NOT_LEADER" | ""
  string leader_hint = 4; // redirect to this node if NOT_LEADER
}

// ── Cluster Info RPC ───────────────────────────────────────────────────────

message ClusterInfoRequest {}
message NodeInfo {
  string node_id   = 1;
  string state     = 2;   // "leader" | "follower" | "candidate"
  int64  term      = 3;
  int64  log_index = 4;
  bool   is_leader = 5;
}
message ClusterInfoResponse {
  repeated NodeInfo nodes = 1;
}

service RaftService {
  rpc RequestVote    (RequestVoteRequest)     returns (RequestVoteResponse);
  rpc AppendEntries  (AppendEntriesRequest)   returns (AppendEntriesResponse);
  rpc InstallSnapshot(InstallSnapshotRequest) returns (InstallSnapshotResponse);
}

service KVService {
  rpc Execute    (KVRequest)          returns (KVResponse);
  rpc ClusterInfo(ClusterInfoRequest) returns (ClusterInfoResponse);
}
```

Generate Python stubs:
```bash
pip install grpcio grpcio-tools
python -m grpc_tools.protoc \
  -I proto/ \
  --python_out=generated/ \
  --grpc_python_out=generated/ \
  proto/raft.proto
```

---

### Step 2 — Raft Log (Session 2, ~60 min)

**File:** `raft/log.py`

The log is the heart of Raft. Every correctness property flows from log discipline.

```python
import json
import os
import threading
from dataclasses import dataclass, asdict
from typing import Optional

@dataclass
class LogEntry:
    index: int      # 1-indexed
    term: int
    command: dict   # {"op": "SET", "key": "x", "value": "1", ...}

    def to_bytes(self) -> bytes:
        return json.dumps(asdict(self)).encode()

    @classmethod
    def from_bytes(cls, data: bytes) -> "LogEntry":
        d = json.loads(data)
        return cls(**d)


class RaftLog:
    """
    Persistent, thread-safe Raft log.

    Invariants:
    - Entries are 1-indexed (index 0 is a sentinel/snapshot placeholder)
    - Once committed, entries are never removed
    - After snapshotting, entries before snapshot_index are discarded
      but snapshot_index and snapshot_term are remembered

    Persistence:
    - Write-ahead log: each append flushes to disk before returning
    - Recovery: replay log file on startup
    - Snapshot: compact log up to snapshot_index, store state machine snapshot
    """

    def __init__(self, node_id: str, storage_dir: str):
        self.node_id = node_id
        self.storage_dir = storage_dir
        os.makedirs(storage_dir, exist_ok=True)
        self._lock = threading.RLock()

        # In-memory log (entries after snapshot)
        self._entries: list[LogEntry] = []

        # Snapshot metadata
        self.snapshot_index: int = 0   # last included index in snapshot
        self.snapshot_term: int = 0    # last included term in snapshot

        self._load_from_disk()

    # ── Core operations ───────────────────────────────────────────────────

    def append(self, entry: LogEntry) -> None:
        """Append one entry. Persists to disk before returning."""
        with self._lock:
            assert entry.index == self.last_index() + 1, \
                f"Gap in log: expected {self.last_index()+1}, got {entry.index}"
            self._entries.append(entry)
            self._persist_entry(entry)

    def append_all(self, entries: list[LogEntry]) -> None:
        """Append multiple entries atomically."""
        with self._lock:
            for entry in entries:
                self._entries.append(entry)
            self._persist_batch(entries)

    def get(self, index: int) -> Optional[LogEntry]:
        """
        Get entry at index. Returns None if index is in snapshot or out of range.
        index is 1-based.
        """
        with self._lock:
            if index <= self.snapshot_index:
                return None   # covered by snapshot
            offset = index - self.snapshot_index - 1
            if 0 <= offset < len(self._entries):
                return self._entries[offset]
            return None

    def get_range(self, start_index: int, end_index: int) -> list[LogEntry]:
        """
        Get entries [start_index, end_index) (exclusive end).
        Returns only entries in memory (not in snapshot).
        """
        with self._lock:
            result = []
            for i in range(start_index, end_index):
                entry = self.get(i)
                if entry is not None:
                    result.append(entry)
            return result

    def truncate_from(self, index: int) -> None:
        """
        Remove all entries at index and beyond.
        Called when leader sends entries that conflict with our log.
        NEVER called on committed entries.

        WARNING: This is the most dangerous operation. Must only be called
        when the entries being removed are not committed.
        """
        with self._lock:
            if index <= self.snapshot_index:
                return  # can't truncate into snapshot
            offset = index - self.snapshot_index - 1
            if offset < len(self._entries):
                self._entries = self._entries[:offset]
                self._rewrite_log()

    def last_index(self) -> int:
        """Return the index of the last log entry (or snapshot_index if log empty)."""
        with self._lock:
            if self._entries:
                return self._entries[-1].index
            return self.snapshot_index

    def last_term(self) -> int:
        """Return the term of the last log entry (or snapshot_term if log empty)."""
        with self._lock:
            if self._entries:
                return self._entries[-1].term
            return self.snapshot_term

    def term_at(self, index: int) -> int:
        """Return term of entry at index. Returns snapshot_term if index == snapshot_index."""
        if index == self.snapshot_index:
            return self.snapshot_term
        entry = self.get(index)
        if entry is None:
            raise IndexError(f"No entry at index {index} (snapshot_index={self.snapshot_index})")
        return entry.term

    # ── Snapshotting ──────────────────────────────────────────────────────

    def compact(self, snapshot_index: int, snapshot_term: int,
                snapshot_data: bytes) -> None:
        """
        Discard all log entries up to and including snapshot_index.
        Store snapshot metadata and data.
        Called after state machine creates a snapshot.

        Steps:
        1. Save snapshot_data to disk: storage_dir/snapshot_{snapshot_index}.bin
        2. Update self.snapshot_index, self.snapshot_term
        3. Remove from self._entries all entries with index <= snapshot_index
        4. Rewrite log file (now shorter)
        5. Delete old snapshot file (if any)
        """
        with self._lock:
            # Save snapshot data
            snap_path = os.path.join(
                self.storage_dir, f"snapshot_{snapshot_index}.bin"
            )
            with open(snap_path, "wb") as f:
                f.write(snapshot_data)

            # Discard log entries covered by snapshot
            self._entries = [
                e for e in self._entries if e.index > snapshot_index
            ]
            self.snapshot_index = snapshot_index
            self.snapshot_term = snapshot_term
            self._rewrite_log()

    # ── Persistence ───────────────────────────────────────────────────────

    def _log_path(self) -> str:
        return os.path.join(self.storage_dir, "raft.log")

    def _persist_entry(self, entry: LogEntry) -> None:
        """Append one entry to log file. fsync for durability."""
        with open(self._log_path(), "ab") as f:
            line = entry.to_bytes() + b"\n"
            f.write(line)
            f.flush()
            os.fsync(f.fileno())

    def _persist_batch(self, entries: list[LogEntry]) -> None:
        """Append batch to log file. Single fsync."""
        with open(self._log_path(), "ab") as f:
            for entry in entries:
                f.write(entry.to_bytes() + b"\n")
            f.flush()
            os.fsync(f.fileno())

    def _rewrite_log(self) -> None:
        """Rewrite log file from current in-memory state (after truncate/compact)."""
        tmp_path = self._log_path() + ".tmp"
        with open(tmp_path, "wb") as f:
            for entry in self._entries:
                f.write(entry.to_bytes() + b"\n")
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, self._log_path())  # atomic rename

    def _load_from_disk(self) -> None:
        """Replay log file on startup."""
        log_path = self._log_path()
        if not os.path.exists(log_path):
            return
        with open(log_path, "rb") as f:
            for line in f:
                line = line.strip()
                if line:
                    try:
                        self._entries.append(LogEntry.from_bytes(line))
                    except Exception as e:
                        print(f"[WARN] Corrupt log entry skipped: {e}")
```

**Tests in `tests/correctness/test_log_matching.py`:**

1. `test_append_sequential` — append 100 entries, verify indices 1–100 are correct
2. `test_truncate_and_reappend` — append 10, truncate from 5, append 5 different entries at 5
3. `test_truncate_then_reload` — truncate, reload from disk, verify entries gone
4. `test_compact_removes_entries` — compact at index 50, verify entries 1–50 gone, 51+ present
5. `test_last_index_after_compact` — last_index() returns 100 after compact at 50 with 100 entries
6. `test_persist_survives_crash` — write 10 entries, reload RaftLog, verify all 10 present
7. `test_rewrite_atomic` — verify no partial state if process killed during rewrite (use tmp file + rename)

---

### Step 3 — Raft Node State Machine (Sessions 3–5, ~180 min)

**File:** `raft/node.py`

This is the largest and most important file. Implement it as a state machine with three states: Follower, Candidate, Leader.

```python
import threading
import time
import random
import logging
from enum import Enum
from typing import Optional, Callable

logger = logging.getLogger(__name__)

class NodeState(Enum):
    FOLLOWER  = "follower"
    CANDIDATE = "candidate"
    LEADER    = "leader"


class RaftNode:
    """
    Implements the Raft consensus algorithm.
    One instance per server process.

    IMPORTANT TIMING CONSTANTS (get these wrong → broken election):
      ELECTION_TIMEOUT_MIN = 150ms  ← must be >> network RTT
      ELECTION_TIMEOUT_MAX = 300ms  ← range must be wide enough to avoid split votes
      HEARTBEAT_INTERVAL   = 50ms   ← must be << ELECTION_TIMEOUT_MIN

    WHY RANDOMIZED TIMEOUTS:
    If all nodes use the same timeout, they all become candidates simultaneously
    → split votes → no winner → repeat forever. Randomization breaks symmetry:
    one node times out first, becomes candidate, requests votes before others
    timeout, wins election. Range [150, 300] gives 2x spread — enough for one
    node to almost always win before others start an election.
    """

    ELECTION_TIMEOUT_MIN = 0.150   # seconds
    ELECTION_TIMEOUT_MAX = 0.300
    HEARTBEAT_INTERVAL   = 0.050

    def __init__(
        self,
        node_id: str,
        peers: list[str],           # list of peer addresses "host:port"
        storage_dir: str,
        apply_callback: Callable,   # called when entry is committed: f(entry) → result
        rpc_client_factory: Callable,  # f(peer_addr) → RaftRPCClient
    ):
        self.node_id = node_id
        self.peers = peers
        self.apply_callback = apply_callback
        self.rpc_client_factory = rpc_client_factory

        # ── Persistent state (must survive crashes) ──────────────────────
        self.current_term: int = 0
        self.voted_for: Optional[str] = None   # candidate_id we voted for this term
        self.log = RaftLog(node_id, storage_dir)

        # ── Volatile state ────────────────────────────────────────────────
        self.state = NodeState.FOLLOWER
        self.commit_index: int = 0   # highest log index known to be committed
        self.last_applied: int = 0   # highest log index applied to state machine
        self.leader_id: Optional[str] = None

        # ── Leader-only volatile state (reset on each election) ──────────
        # next_index[peer]: next log index to send to that peer
        self.next_index: dict[str, int] = {}
        # match_index[peer]: highest log index known to be replicated on peer
        self.match_index: dict[str, int] = {}

        # ── Synchronization ───────────────────────────────────────────────
        self._lock = threading.RLock()
        self._election_timer = None
        self._heartbeat_timer = None
        self._apply_event = threading.Event()

        # ── Pending client futures (for linearizable writes) ──────────────
        # map: log_index → threading.Event that is set when entry is applied
        self._pending: dict[int, dict] = {}

        # Load persistent state from disk
        self._load_persistent_state()

    # ── Public API ────────────────────────────────────────────────────────

    def start(self) -> None:
        """Start the node. Begins as follower, resets election timer."""
        self._reset_election_timer()
        threading.Thread(target=self._apply_loop, daemon=True).start()
        logger.info(f"[{self.node_id}] Started (term={self.current_term})")

    def stop(self) -> None:
        """Gracefully stop the node."""
        if self._election_timer:
            self._election_timer.cancel()
        if self._heartbeat_timer:
            self._heartbeat_timer.cancel()

    def submit(self, command: dict) -> tuple[bool, Optional[int], Optional[str]]:
        """
        Submit a command to be replicated.
        Only works if this node is the leader.

        Returns: (success, log_index, leader_hint)
          success=True: command appended to log (not yet committed)
          success=False, leader_hint=addr: redirect client to leader
        """
        with self._lock:
            if self.state != NodeState.LEADER:
                return False, None, self.leader_id

            entry = LogEntry(
                index=self.log.last_index() + 1,
                term=self.current_term,
                command=command,
            )
            self.log.append(entry)

            # Initialize a pending future for this index
            event = threading.Event()
            self._pending[entry.index] = {"event": event, "result": None}

            logger.debug(f"[{self.node_id}] Appended entry {entry.index} (term {entry.term})")
            return True, entry.index, None

    def wait_for_commit(self, log_index: int, timeout: float = 5.0) -> Optional[dict]:
        """
        Wait until log_index is committed and applied.
        Returns the result from apply_callback, or None on timeout.
        """
        with self._lock:
            pending = self._pending.get(log_index)
        if pending is None:
            return None
        pending["event"].wait(timeout=timeout)
        return pending.get("result")

    def is_leader(self) -> bool:
        with self._lock:
            return self.state == NodeState.LEADER

    def get_state(self) -> dict:
        with self._lock:
            return {
                "node_id": self.node_id,
                "state": self.state.value,
                "term": self.current_term,
                "leader_id": self.leader_id,
                "commit_index": self.commit_index,
                "last_applied": self.last_applied,
                "log_length": self.log.last_index(),
            }

    # ── RequestVote RPC handler ────────────────────────────────────────────

    def handle_request_vote(self, req) -> dict:
        """
        Called when we receive a RequestVote RPC from a candidate.

        GRANT VOTE if all conditions are true:
        1. req.term >= self.current_term
        2. We haven't voted for anyone else this term
           (voted_for is None or voted_for == req.candidate_id)
        3. Candidate's log is at least as up-to-date as ours:
           - candidate's last_log_term > our last term, OR
           - last terms equal AND candidate's last_log_index >= our last index

        If req.term > current_term: convert to follower first (update term).
        If we grant vote: reset election timer (we just acknowledged a valid candidate).
        """
        with self._lock:
            # If we see a higher term, update and convert to follower
            if req.term > self.current_term:
                self._become_follower(req.term)

            vote_granted = False

            term_ok = req.term >= self.current_term
            already_voted = (self.voted_for is None or
                            self.voted_for == req.candidate_id)
            log_ok = self._candidate_log_is_up_to_date(
                req.last_log_index, req.last_log_term
            )

            if term_ok and already_voted and log_ok:
                self.voted_for = req.candidate_id
                self._save_persistent_state()
                self._reset_election_timer()  # don't start election if valid candidate exists
                vote_granted = True
                logger.info(f"[{self.node_id}] Voted for {req.candidate_id} in term {req.term}")

            return {"term": self.current_term, "vote_granted": vote_granted}

    def _candidate_log_is_up_to_date(self, cand_last_index: int, cand_last_term: int) -> bool:
        """
        Raft's log up-to-date comparison.
        A log is more up-to-date if:
          - Its last entry has a higher term, OR
          - Same last term AND same or longer log length
        """
        our_last_term = self.log.last_term()
        our_last_index = self.log.last_index()
        if cand_last_term != our_last_term:
            return cand_last_term > our_last_term
        return cand_last_index >= our_last_index

    # ── AppendEntries RPC handler ──────────────────────────────────────────

    def handle_append_entries(self, req) -> dict:
        """
        Called when we receive an AppendEntries RPC from the leader.
        Both heartbeats (empty entries) and real entries use this.

        SUCCESS conditions:
        1. req.term >= self.current_term (reject stale leaders)
        2. Our log contains an entry at prev_log_index with term prev_log_term
           (Log Matching Property check)

        ON SUCCESS:
        1. If any existing entries conflict with new ones: truncate and replace
        2. Append any new entries not in log
        3. Update commit_index = min(req.leader_commit, index of last new entry)
        4. Signal apply loop

        CONFLICT OPTIMIZATION (speeds up log catchup):
        Instead of backing up one entry at a time, return:
          conflict_term = term at conflict_index
          conflict_index = first index with that term
        Leader can skip back an entire term worth of entries at once.
        """
        with self._lock:
            if req.term < self.current_term:
                return {"term": self.current_term, "success": False,
                        "conflict_index": 0, "conflict_term": 0}

            # Valid leader: update term if needed, reset to follower
            if req.term > self.current_term:
                self._become_follower(req.term)
            else:
                self.state = NodeState.FOLLOWER
            self.leader_id = req.leader_id
            self._reset_election_timer()

            # Check log consistency at prev_log_index
            if req.prev_log_index > 0:
                if req.prev_log_index > self.log.last_index():
                    # We don't have this entry at all
                    return {"term": self.current_term, "success": False,
                            "conflict_index": self.log.last_index() + 1,
                            "conflict_term": 0}

                our_term = self.log.term_at(req.prev_log_index)
                if our_term != req.prev_log_term:
                    # Conflict: find first index with conflicting term
                    conflict_term = our_term
                    conflict_index = req.prev_log_index
                    while conflict_index > 1:
                        if self.log.term_at(conflict_index - 1) != conflict_term:
                            break
                        conflict_index -= 1
                    return {"term": self.current_term, "success": False,
                            "conflict_index": conflict_index,
                            "conflict_term": conflict_term}

            # Append new entries, truncating conflicts
            for entry in req.entries:
                existing = self.log.get(entry.index)
                if existing is not None:
                    if existing.term != entry.term:
                        # Conflict: truncate from here
                        self.log.truncate_from(entry.index)
                        self.log.append(entry)
                    # else: identical entry, skip
                else:
                    self.log.append(entry)

            # Update commit index
            if req.leader_commit > self.commit_index:
                last_new_index = (req.entries[-1].index if req.entries
                                  else req.prev_log_index)
                self.commit_index = min(req.leader_commit, last_new_index)
                self._apply_event.set()

            return {"term": self.current_term, "success": True,
                    "conflict_index": 0, "conflict_term": 0}

    # ── Election ──────────────────────────────────────────────────────────

    def _reset_election_timer(self) -> None:
        """Reset election timeout with randomized duration."""
        if self._election_timer:
            self._election_timer.cancel()
        timeout = random.uniform(
            self.ELECTION_TIMEOUT_MIN,
            self.ELECTION_TIMEOUT_MAX
        )
        self._election_timer = threading.Timer(timeout, self._start_election)
        self._election_timer.daemon = True
        self._election_timer.start()

    def _start_election(self) -> None:
        """
        Called when election timeout fires. Become candidate and request votes.

        ALGORITHM:
        1. Increment current_term
        2. Vote for self
        3. Reset election timer (in case this election fails)
        4. Send RequestVote to all peers in parallel
        5. Count votes. If majority (including self): become leader.
        6. If any peer has higher term: revert to follower.
        """
        with self._lock:
            if self.state == NodeState.LEADER:
                return  # don't start election if already leader

            self.current_term += 1
            self.state = NodeState.CANDIDATE
            self.voted_for = self.node_id
            self.leader_id = None
            self._save_persistent_state()
            term = self.current_term
            last_index = self.log.last_index()
            last_term = self.log.last_term()
            logger.info(f"[{self.node_id}] Starting election for term {term}")

        self._reset_election_timer()

        # Request votes from all peers in parallel
        votes = [True]  # vote for self
        vote_lock = threading.Lock()

        def request_vote_from(peer: str):
            try:
                client = self.rpc_client_factory(peer)
                resp = client.request_vote({
                    "term": term,
                    "candidate_id": self.node_id,
                    "last_log_index": last_index,
                    "last_log_term": last_term,
                })
                with vote_lock:
                    if resp["term"] > term:
                        with self._lock:
                            self._become_follower(resp["term"])
                        return
                    if resp["vote_granted"]:
                        votes.append(True)
            except Exception as e:
                logger.debug(f"[{self.node_id}] RequestVote to {peer} failed: {e}")

        threads = [
            threading.Thread(target=request_vote_from, args=(p,))
            for p in self.peers
        ]
        for t in threads: t.start()
        for t in threads: t.join(timeout=0.1)  # don't wait forever

        with self._lock:
            if self.state != NodeState.CANDIDATE or self.current_term != term:
                return  # state changed during election

            majority = (len(self.peers) + 1) // 2 + 1
            if len(votes) >= majority:
                self._become_leader()

    def _become_leader(self) -> None:
        """Called when we win an election. Must hold self._lock."""
        assert self.state == NodeState.CANDIDATE
        self.state = NodeState.LEADER
        self.leader_id = self.node_id

        # Initialize leader state for all peers
        next_idx = self.log.last_index() + 1
        for peer in self.peers:
            self.next_index[peer] = next_idx
            self.match_index[peer] = 0

        logger.info(f"[{self.node_id}] Became LEADER for term {self.current_term}")

        # Start sending heartbeats immediately
        self._send_heartbeats()

    def _become_follower(self, new_term: int) -> None:
        """Revert to follower state. Must hold self._lock."""
        self.state = NodeState.FOLLOWER
        self.current_term = new_term
        self.voted_for = None
        self.leader_id = None
        self._save_persistent_state()

    # ── Log Replication ───────────────────────────────────────────────────

    def _send_heartbeats(self) -> None:
        """
        Send AppendEntries to all peers (heartbeat if no new entries).
        Called repeatedly while leader.
        """
        with self._lock:
            if self.state != NodeState.LEADER:
                return

        def replicate_to(peer: str):
            self._replicate_to_peer(peer)

        threads = [
            threading.Thread(target=replicate_to, args=(p,), daemon=True)
            for p in self.peers
        ]
        for t in threads: t.start()

        # Schedule next heartbeat
        with self._lock:
            if self.state == NodeState.LEADER:
                self._heartbeat_timer = threading.Timer(
                    self.HEARTBEAT_INTERVAL, self._send_heartbeats
                )
                self._heartbeat_timer.daemon = True
                self._heartbeat_timer.start()

    def _replicate_to_peer(self, peer: str) -> None:
        """
        Send AppendEntries to one peer. Handles retries and log backtracking.

        ALGORITHM:
        1. Get next_index for this peer
        2. If peer is too far behind (next_index <= snapshot_index):
           send InstallSnapshot instead
        3. Build AppendEntries:
           prev_log_index = next_index - 1
           prev_log_term = term at prev_log_index
           entries = log entries from next_index to last_index
        4. Send RPC
        5. On success:
           match_index[peer] = last sent index
           next_index[peer] = match_index + 1
           Update commit_index (if majority now has entry)
        6. On failure (log inconsistency):
           Decrement next_index[peer] using conflict optimization
           Retry immediately
        """
        with self._lock:
            if self.state != NodeState.LEADER:
                return
            term = self.current_term
            leader_commit = self.commit_index
            prev_index = self.next_index.get(peer, 1) - 1
            prev_term = (self.log.term_at(prev_index)
                        if prev_index > 0 else 0)
            entries = self.log.get_range(
                self.next_index.get(peer, 1),
                self.log.last_index() + 1
            )

        try:
            client = self.rpc_client_factory(peer)
            resp = client.append_entries({
                "term": term,
                "leader_id": self.node_id,
                "prev_log_index": prev_index,
                "prev_log_term": prev_term,
                "entries": entries,
                "leader_commit": leader_commit,
            })

            with self._lock:
                if resp["term"] > self.current_term:
                    self._become_follower(resp["term"])
                    return

                if self.state != NodeState.LEADER:
                    return

                if resp["success"]:
                    if entries:
                        self.match_index[peer] = entries[-1].index
                        self.next_index[peer] = entries[-1].index + 1
                        self._advance_commit_index()
                else:
                    # Conflict: back up using conflict optimization
                    conflict_index = resp.get("conflict_index", 0)
                    conflict_term = resp.get("conflict_term", 0)
                    if conflict_term > 0:
                        # Find last entry in our log with conflict_term
                        new_next = conflict_index
                        for e in reversed(self.log.get_range(1, self.log.last_index() + 1)):
                            if e.term == conflict_term:
                                new_next = e.index + 1
                                break
                        self.next_index[peer] = max(1, new_next)
                    else:
                        self.next_index[peer] = max(1, conflict_index)

        except Exception as e:
            logger.debug(f"[{self.node_id}] AppendEntries to {peer} failed: {e}")

    def _advance_commit_index(self) -> None:
        """
        Check if any new entries can be committed.
        Must hold self._lock.

        An entry at index N can be committed if:
        1. entry.term == current_term (Raft only directly commits entries from current term)
        2. A majority of servers have the entry: match_index[peer] >= N for majority

        Advance commit_index to the highest such N.
        """
        for n in range(self.log.last_index(), self.commit_index, -1):
            entry = self.log.get(n)
            if entry is None or entry.term != self.current_term:
                continue
            # Count how many have this entry
            count = 1  # leader has it
            for peer in self.peers:
                if self.match_index.get(peer, 0) >= n:
                    count += 1
            majority = (len(self.peers) + 1) // 2 + 1
            if count >= majority:
                self.commit_index = n
                self._apply_event.set()
                break

    # ── Apply Loop ────────────────────────────────────────────────────────

    def _apply_loop(self) -> None:
        """
        Background thread: apply committed entries to state machine.
        Runs forever. Wakes up when commit_index advances.

        For each entry from last_applied+1 to commit_index:
          result = self.apply_callback(entry)
          if entry.index in self._pending: set event with result
          last_applied += 1
        """
        while True:
            self._apply_event.wait()
            self._apply_event.clear()

            with self._lock:
                while self.last_applied < self.commit_index:
                    self.last_applied += 1
                    entry = self.log.get(self.last_applied)
                    if entry is None:
                        continue

                    result = self.apply_callback(entry)

                    if self.last_applied in self._pending:
                        pending = self._pending.pop(self.last_applied)
                        pending["result"] = result
                        pending["event"].set()

    # ── Persistent State ──────────────────────────────────────────────────

    def _save_persistent_state(self) -> None:
        """Save current_term and voted_for to disk. Must hold self._lock."""
        import json, os
        state_path = os.path.join(
            self.log.storage_dir, "raft_state.json"
        )
        with open(state_path + ".tmp", "w") as f:
            json.dump({
                "current_term": self.current_term,
                "voted_for": self.voted_for,
            }, f)
            f.flush()
            os.fsync(f.fileno())
        os.replace(state_path + ".tmp", state_path)

    def _load_persistent_state(self) -> None:
        """Load current_term and voted_for from disk on startup."""
        import json, os
        state_path = os.path.join(
            self.log.storage_dir, "raft_state.json"
        )
        if os.path.exists(state_path):
            with open(state_path) as f:
                data = json.load(f)
            self.current_term = data.get("current_term", 0)
            self.voted_for = data.get("voted_for")
```

---

### Step 4 — KV State Machine (Session 6, ~45 min)

**File:** `kv/store.py`

```python
import threading
import json
import pickle
from pathlib import Path


class KVStateMachine:
    """
    Simple in-memory key-value store driven by Raft log.
    Implements the Raft state machine interface.

    LINEARIZABILITY:
    To prevent duplicate command execution (if a client retries after a timeout
    but the original command was committed), track the last applied sequence
    number per client. If we see a seq_num we already applied: return cached result.

    This is the "client session" deduplication from the Raft paper Section 8.
    """

    def __init__(self):
        self._data: dict[str, str] = {}
        self._lock = threading.RLock()
        # Deduplication: client_id → {seq_num, result}
        self._client_sessions: dict[str, dict] = {}

    def apply(self, entry) -> dict:
        """
        Apply one committed log entry to state machine.
        Called by RaftNode._apply_loop.

        entry.command structure:
        {
          "op": "GET" | "SET" | "DELETE",
          "key": str,
          "value": str (SET only),
          "client_id": str,
          "seq_num": int,
        }

        Returns result dict: {"success": bool, "value": str, "error": str}
        """
        cmd = entry.command
        client_id = cmd.get("client_id", "")
        seq_num = cmd.get("seq_num", 0)

        with self._lock:
            # Deduplication check
            if client_id in self._client_sessions:
                session = self._client_sessions[client_id]
                if session["seq_num"] == seq_num:
                    return session["result"]   # return cached result

            op = cmd.get("op")
            key = cmd.get("key", "")

            if op == "GET":
                value = self._data.get(key)
                result = ({"success": True, "value": value, "error": ""}
                         if value is not None
                         else {"success": False, "value": "", "error": "NOT_FOUND"})

            elif op == "SET":
                self._data[key] = cmd.get("value", "")
                result = {"success": True, "value": "", "error": ""}

            elif op == "DELETE":
                existed = key in self._data
                self._data.pop(key, None)
                result = ({"success": True, "value": "", "error": ""}
                         if existed
                         else {"success": False, "value": "", "error": "NOT_FOUND"})

            else:
                result = {"success": False, "value": "", "error": f"UNKNOWN_OP:{op}"}

            # Update client session for deduplication
            if client_id:
                self._client_sessions[client_id] = {
                    "seq_num": seq_num,
                    "result": result,
                }

            return result

    def snapshot(self) -> bytes:
        """Serialize full state for InstallSnapshot."""
        with self._lock:
            return pickle.dumps({
                "data": self._data.copy(),
                "client_sessions": self._client_sessions.copy(),
            })

    def restore(self, snapshot_data: bytes) -> None:
        """Restore state from snapshot."""
        state = pickle.loads(snapshot_data)
        with self._lock:
            self._data = state["data"]
            self._client_sessions = state["client_sessions"]

    def get_all(self) -> dict[str, str]:
        """Return copy of all data (for debugging/inspection)."""
        with self._lock:
            return self._data.copy()
```

---

### Step 5 — Consistent Hashing (Session 7, ~45 min)

**File:** `routing/consistent_hash.py`

```python
"""
Consistent hashing ring with virtual nodes.

WHY CONSISTENT HASHING:
  Naive hashing: key → hash(key) % num_nodes
  Problem: when you add/remove a node, almost ALL keys remap.
  With 100 nodes, removing 1 should affect ~1% of keys, not 99%.

  Consistent hashing: place nodes on a ring (0..2^32).
  Each key maps to the nearest node clockwise.
  Adding/removing a node only affects keys in its segment (1/N of all keys).

VIRTUAL NODES:
  With few physical nodes, their positions on the ring may cluster unevenly
  → some nodes get 2x the load of others.
  Virtual nodes: each physical node gets V copies on the ring.
  V=150 is the standard (used by Cassandra, DynamoDB, etc.).
  With V=150 and 3 nodes: 450 points on ring → much more even distribution.
"""

import hashlib
import bisect
from typing import Optional

class ConsistentHashRing:
    def __init__(self, virtual_nodes: int = 150):
        self.virtual_nodes = virtual_nodes
        self._ring: dict[int, str] = {}        # hash_point → node_id
        self._sorted_keys: list[int] = []       # sorted hash points

    def _hash(self, key: str) -> int:
        """MD5 hash of key, truncated to 32-bit int."""
        return int(hashlib.md5(key.encode()).hexdigest(), 16) % (2**32)

    def _virtual_key(self, node_id: str, replica: int) -> str:
        return f"{node_id}#vnode{replica}"

    def add_node(self, node_id: str) -> None:
        """
        Add a node to the ring.
        Creates virtual_nodes hash points for this node.
        After adding, keys previously mapped to the next-clockwise node
        that now fall in this node's new segment are remapped to this node.
        (Only those keys — all others unaffected.)
        """
        for i in range(self.virtual_nodes):
            point = self._hash(self._virtual_key(node_id, i))
            self._ring[point] = node_id
            bisect.insort(self._sorted_keys, point)

    def remove_node(self, node_id: str) -> None:
        """
        Remove a node from the ring.
        Its keys are remapped to the next clockwise node.
        """
        for i in range(self.virtual_nodes):
            point = self._hash(self._virtual_key(node_id, i))
            if point in self._ring:
                del self._ring[point]
                idx = bisect.bisect_left(self._sorted_keys, point)
                if idx < len(self._sorted_keys) and self._sorted_keys[idx] == point:
                    self._sorted_keys.pop(idx)

    def get_node(self, key: str) -> Optional[str]:
        """
        Return the node responsible for the given key.
        Finds the nearest clockwise node on the ring.
        """
        if not self._ring:
            return None
        point = self._hash(key)
        idx = bisect.bisect_right(self._sorted_keys, point)
        if idx == len(self._sorted_keys):
            idx = 0   # wrap around
        return self._ring[self._sorted_keys[idx]]

    def get_nodes_for_key(self, key: str, n: int) -> list[str]:
        """
        Return n distinct nodes for key (for replication).
        Traverses ring clockwise, collecting distinct nodes.
        """
        if not self._ring:
            return []
        point = self._hash(key)
        idx = bisect.bisect_right(self._sorted_keys, point)

        nodes = []
        seen = set()
        for _ in range(len(self._sorted_keys)):
            idx = idx % len(self._sorted_keys)
            node = self._ring[self._sorted_keys[idx]]
            if node not in seen:
                nodes.append(node)
                seen.add(node)
            if len(nodes) == n:
                break
            idx += 1
        return nodes

    def distribution(self) -> dict[str, int]:
        """Return {node_id: virtual_node_count} for load analysis."""
        counts: dict[str, int] = {}
        for node in self._ring.values():
            counts[node] = counts.get(node, 0) + 1
        return counts
```

---

### Step 6 — Client Library (Session 8, ~45 min)

**File:** `client/kv_client.py`

```python
"""
KV store client with:
- Automatic leader discovery and tracking
- Retry on leader change (with exponential backoff)
- Client-side deduplication (seq_num per client session)
- Connection pooling (reuse gRPC channels)
"""
import time
import uuid
import threading
import grpc
from generated import raft_pb2, raft_pb2_grpc

class KVClient:
    def __init__(
        self,
        nodes: list[str],       # all node addresses ["host:port", ...]
        timeout: float = 5.0,
        max_retries: int = 5,
    ):
        self.nodes = nodes
        self.timeout = timeout
        self.max_retries = max_retries
        self.client_id = str(uuid.uuid4())
        self._seq_num = 0
        self._seq_lock = threading.Lock()
        self._leader_hint: str = nodes[0]   # start with first node, discover leader
        self._channels: dict[str, grpc.Channel] = {}

    def _next_seq_num(self) -> int:
        with self._seq_lock:
            self._seq_num += 1
            return self._seq_num

    def _get_stub(self, addr: str):
        if addr not in self._channels:
            self._channels[addr] = grpc.insecure_channel(addr)
        return raft_pb2_grpc.KVServiceStub(self._channels[addr])

    def _execute(self, op: str, key: str, value: str = "") -> dict:
        """
        Send KV command. Retry on NOT_LEADER, following leader_hint.
        Retry on connection error (try other nodes).

        Deduplication: same seq_num on retry → idempotent at server.
        """
        seq_num = self._next_seq_num()
        tried = set()

        for attempt in range(self.max_retries):
            addr = self._leader_hint
            tried.add(addr)

            try:
                stub = self._get_stub(addr)
                req = raft_pb2.KVRequest(
                    op=raft_pb2.KVRequest.Op.Value(op),
                    key=key,
                    value=value,
                    client_id=self.client_id,
                    seq_num=seq_num,
                )
                resp = stub.Execute(req, timeout=self.timeout)

                if resp.error == "NOT_LEADER":
                    if resp.leader_hint:
                        self._leader_hint = resp.leader_hint
                    else:
                        # No hint: try next node
                        untried = [n for n in self.nodes if n not in tried]
                        self._leader_hint = untried[0] if untried else self.nodes[0]
                    time.sleep(0.1 * (2 ** attempt))   # exponential backoff
                    continue

                return {
                    "success": resp.success,
                    "value": resp.value,
                    "error": resp.error,
                }

            except grpc.RpcError:
                # Node unreachable: try next
                untried = [n for n in self.nodes if n not in tried]
                if untried:
                    self._leader_hint = untried[0]
                time.sleep(0.1 * (2 ** attempt))

        raise TimeoutError(f"Failed after {self.max_retries} retries")

    def get(self, key: str) -> str | None:
        """Get value for key. Returns None if not found."""
        result = self._execute("GET", key)
        if result["error"] == "NOT_FOUND":
            return None
        return result["value"]

    def set(self, key: str, value: str) -> bool:
        """Set key=value. Returns True on success."""
        return self._execute("SET", key, value)["success"]

    def delete(self, key: str) -> bool:
        """Delete key. Returns True if key existed."""
        return self._execute("DELETE", key)["success"]

    def close(self) -> None:
        for channel in self._channels.values():
            channel.close()
```

---

### Step 7 — Chaos Test Suite (Sessions 9–10, ~90 min)

**File:** `tests/chaos/test_leader_failure.py`

```python
"""
Chaos tests: verify Raft correctness under node failures.

These tests use Docker to kill/restart nodes during operations.
Run with: pytest tests/chaos/ -v --timeout=30
"""
import docker
import pytest
import time
import threading
from client.kv_client import KVClient

CLUSTER_NODES = [
    "localhost:50051",
    "localhost:50052",
    "localhost:50053",
    "localhost:50054",
    "localhost:50055",
]
CONTAINER_NAMES = [
    "raft-node-1",
    "raft-node-2",
    "raft-node-3",
    "raft-node-4",
    "raft-node-5",
]


@pytest.fixture
def docker_client():
    return docker.from_env()


@pytest.fixture
def kv_client():
    client = KVClient(CLUSTER_NODES)
    yield client
    client.close()


def get_leader_container(docker_client):
    """Find which container is currently the leader."""
    client = KVClient(CLUSTER_NODES)
    for node_addr in CLUSTER_NODES:
        try:
            # Query each node's state
            import grpc
            from generated import raft_pb2, raft_pb2_grpc
            channel = grpc.insecure_channel(node_addr)
            stub = raft_pb2_grpc.KVServiceStub(channel)
            resp = stub.ClusterInfo(raft_pb2.ClusterInfoRequest(), timeout=1.0)
            for node_info in resp.nodes:
                if node_info.is_leader:
                    # Map port to container name
                    port = int(node_addr.split(":")[1])
                    idx = 50051 - port  # port 50051 → index 0, etc.
                    # Actually: ports are 50051-50055 → containers 1-5
                    container_idx = port - 50051
                    return CONTAINER_NAMES[container_idx], node_addr
        except Exception:
            continue
    return None, None


class TestLeaderFailure:

    def test_leader_failure_elects_new_leader(self, docker_client, kv_client):
        """
        Kill leader. Verify new leader elected within 2 seconds.
        Verify keys written before failure are still readable.
        """
        # Write before killing leader
        assert kv_client.set("before_kill", "value1")

        # Find and kill leader
        leader_container, leader_addr = get_leader_container(docker_client)
        assert leader_container is not None
        docker_client.containers.get(leader_container).kill(signal="SIGKILL")

        # Wait for new leader (max 2 seconds per spec)
        start = time.time()
        new_leader_elected = False
        while time.time() - start < 2.0:
            try:
                # Any write will fail if no leader, succeed if new leader elected
                if kv_client.set("probe_key", "probe"):
                    new_leader_elected = True
                    break
            except Exception:
                time.sleep(0.1)

        assert new_leader_elected, "New leader not elected within 2 seconds"

        # Verify data from before failure is intact
        assert kv_client.get("before_kill") == "value1"

        # Restart killed container for cleanup
        docker_client.containers.get(leader_container).restart()

    def test_minority_failure_no_data_loss(self, docker_client, kv_client):
        """
        Kill minority (2 of 5 nodes). Cluster must remain available.
        All writes must be readable.
        """
        written = {}
        for i in range(10):
            key = f"key_{i}"
            value = f"value_{i}"
            assert kv_client.set(key, value)
            written[key] = value

        # Kill 2 nodes (minority of 5)
        docker_client.containers.get(CONTAINER_NAMES[3]).kill(signal="SIGKILL")
        docker_client.containers.get(CONTAINER_NAMES[4]).kill(signal="SIGKILL")

        time.sleep(0.5)  # allow state to settle

        # Cluster must still serve reads (3 nodes = majority of 5)
        for key, expected_value in written.items():
            assert kv_client.get(key) == expected_value

        # Writes must still work
        assert kv_client.set("after_failure", "still_working")

        # Restart for cleanup
        docker_client.containers.get(CONTAINER_NAMES[3]).restart()
        docker_client.containers.get(CONTAINER_NAMES[4]).restart()

    def test_majority_failure_cluster_unavailable(self, docker_client, kv_client):
        """
        Kill majority (3 of 5 nodes). Cluster must refuse writes (no quorum).
        Cluster must recover when nodes come back.
        """
        # Write before majority failure
        assert kv_client.set("pre_failure", "exists")

        # Kill majority
        for name in CONTAINER_NAMES[2:]:
            docker_client.containers.get(name).kill(signal="SIGKILL")

        time.sleep(0.5)

        # Writes must fail (or time out) — no quorum
        import pytest
        with pytest.raises((TimeoutError, Exception)):
            kv_client.set("during_failure", "should_fail")

        # Restart nodes
        for name in CONTAINER_NAMES[2:]:
            docker_client.containers.get(name).restart()

        # Wait for recovery
        time.sleep(2.0)

        # Cluster must recover and pre-failure data must be intact
        assert kv_client.get("pre_failure") == "exists"

    def test_concurrent_writes_all_committed_or_none(self, docker_client, kv_client):
        """
        Concurrent writes from 10 threads. Kill leader mid-way.
        Verify: no key has a partial value. Each key is either at its
        final value or not present.
        """
        keys = [f"concurrent_{i}" for i in range(20)]
        results = {}
        errors = []

        def write_key(key: str):
            try:
                ok = kv_client.set(key, f"value_of_{key}")
                results[key] = ok
            except Exception as e:
                errors.append((key, str(e)))

        threads = [threading.Thread(target=write_key, args=(k,)) for k in keys]

        # Start writes and kill leader after 100ms
        for t in threads: t.start()
        time.sleep(0.1)
        leader_container, _ = get_leader_container(docker_client)
        if leader_container:
            docker_client.containers.get(leader_container).kill(signal="SIGKILL")

        for t in threads: t.join(timeout=10)

        time.sleep(2.0)  # allow recovery

        # Verify: every written key has correct value (atomicity)
        for key in keys:
            val = kv_client.get(key)
            if val is not None:
                assert val == f"value_of_{key}", \
                    f"Corrupted value for {key}: expected 'value_of_{key}', got '{val}'"

        docker_client.containers.get(leader_container).restart()
```

---

### Step 8 — Docker Compose (Session 11, ~45 min)

**`docker-compose.yml`:**

```yaml
version: "3.9"

x-node-common: &node-common
  build: .
  restart: unless-stopped
  environment:
    - PEERS=raft-node-1:50051,raft-node-2:50052,raft-node-3:50053,raft-node-4:50054,raft-node-5:50055

services:
  raft-node-1:
    <<: *node-common
    container_name: raft-node-1
    environment:
      - NODE_ID=node-1
      - PORT=50051
      - PEERS=raft-node-1:50051,raft-node-2:50052,raft-node-3:50053,raft-node-4:50054,raft-node-5:50055
    ports:
      - "50051:50051"
    volumes:
      - node1_data:/data/raft

  raft-node-2:
    <<: *node-common
    container_name: raft-node-2
    environment:
      - NODE_ID=node-2
      - PORT=50052
      - PEERS=raft-node-1:50051,raft-node-2:50052,raft-node-3:50053,raft-node-4:50054,raft-node-5:50055
    ports:
      - "50052:50052"
    volumes:
      - node2_data:/data/raft

  raft-node-3:
    <<: *node-common
    container_name: raft-node-3
    environment:
      - NODE_ID=node-3
      - PORT=50053
      - PEERS=raft-node-1:50051,raft-node-2:50052,raft-node-3:50053,raft-node-4:50054,raft-node-5:50055
    ports:
      - "50053:50053"
    volumes:
      - node3_data:/data/raft

  raft-node-4:
    <<: *node-common
    container_name: raft-node-4
    environment:
      - NODE_ID=node-4
      - PORT=50054
      - PEERS=raft-node-1:50051,raft-node-2:50052,raft-node-3:50053,raft-node-4:50054,raft-node-5:50055
    ports:
      - "50054:50054"
    volumes:
      - node4_data:/data/raft

  raft-node-5:
    <<: *node-common
    container_name: raft-node-5
    environment:
      - NODE_ID=node-5
      - PORT=50055
      - PEERS=raft-node-1:50051,raft-node-2:50052,raft-node-3:50053,raft-node-4:50054,raft-node-5:50055
    ports:
      - "50055:50055"
    volumes:
      - node5_data:/data/raft

volumes:
  node1_data:
  node2_data:
  node3_data:
  node4_data:
  node5_data:
```

**`Dockerfile`:**

```dockerfile
FROM python:3.11-slim

WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends gcc && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .
RUN pip install -e .

CMD python -m kv.server \
    --node-id $NODE_ID \
    --port $PORT \
    --peers $PEERS \
    --storage-dir /data/raft
```

---

## 7. Definition of Done

```bash
# 1. Cluster starts and elects leader
docker compose up -d
sleep 3
python cmd/kvctl.py cluster-info
# Must show exactly 1 LEADER and 4 FOLLOWER nodes

# 2. Basic operations work
python cmd/kvctl.py set mykey "hello"
# OK
python cmd/kvctl.py get mykey
# hello
python cmd/kvctl.py delete mykey
# OK
python cmd/kvctl.py get mykey
# NOT_FOUND

# 3. Leader failure → new leader in < 2 seconds
LEADER=$(python cmd/kvctl.py cluster-info | grep LEADER | awk '{print $1}')
python cmd/kvctl.py set before "exists"
docker kill raft-node-1    # or whichever is leader
sleep 2
python cmd/kvctl.py get before
# exists                   ← data preserved
python cmd/kvctl.py cluster-info
# Different node is now LEADER

# 4. Minority failure: cluster still serves
docker kill raft-node-4 raft-node-5
python cmd/kvctl.py set during "minority_failure"
# OK                       ← 3 nodes still form quorum

# 5. Correctness tests pass
pytest tests/correctness/ -v
# 0 failed

# 6. Chaos tests pass
pytest tests/chaos/ -v --timeout=30
# 0 failed

# 7. Log matching invariant verified
pytest tests/correctness/test_log_matching.py -v
# All invariant checks pass
```

---

## 8. Things You Must Be Able to Explain

1. What is the Log Matching Property and how does AppendEntries enforce it?
2. Why does Raft only commit entries from the current term? (Leader Completeness)
3. What is the conflict optimization in AppendEntries responses and why does it matter?
4. Why must election timeouts be randomized? What happens if they're all the same?
5. What is the purpose of voted_for persistence across crashes?
6. Why does Raft need a majority (quorum) and not just more-than-half?
7. What is log compaction (snapshotting) and when is it triggered?
8. How does client deduplication (seq_num) prevent double-apply?
9. What is a network partition and how does Raft prevent split-brain?
10. What does "linearizable read" mean and how does Raft provide it?

---

## 9. Common Mistakes to Avoid

| Mistake | Consequence | Fix |
|---------|-------------|-----|
| Not persisting voted_for | Node crashes, restarts, votes for two different candidates in same term | Always fsync voted_for before responding to RequestVote |
| Committing entries from old terms | Leader Completeness violated — safety bug | Only advance commit_index when entry.term == current_term |
| Truncating committed entries | Data loss, invariant violation | Only truncate entries AFTER commit_index |
| Fixed election timeout | All nodes become candidates simultaneously → split votes forever | Randomize in [150ms, 300ms] |
| Heartbeat interval >= election timeout | Followers always time out → constant elections | HEARTBEAT (50ms) << ELECTION_TIMEOUT_MIN (150ms) |
| Not resetting election timer on heartbeat | Node starts election even though leader is alive | Reset timer in handle_append_entries on any valid AppendEntries |
| Releasing lock during RPC call | Race conditions — other threads modify state during RPC | Make a copy of needed state, release lock, send RPC, reacquire lock to process response |
| match_index not initialized to 0 | Leader thinks followers have entries they don't | Initialize match_index[peer] = 0 on becoming leader |

---

## 10. How This Connects to the Rest of the Plan

| Future Project | How P8 Feeds It |
|----------------|----------------|
| **P40** (DB from Scratch) | WAL + recovery in P40 is Raft log without consensus |
| **P41** (System Design Portfolio) | Distributed KV store is a canonical system design problem |
| **P46** (Real-Time ML Pipeline) | Kafka is essentially a distributed log — same concepts |
| **P49** (Distributed Training) | AllReduce is a consensus-like coordination problem |
| **Blog posts** | "I implemented Raft from scratch" is a perennial top-performing blog post |
| **Google SRE interviews** | Raft implementation experience is the highest signal for distributed systems roles |

---

## 11. Time Breakdown

| Session | What You Do | Time |
|---------|-------------|------|
| 1 | Proto definitions + gRPC codegen | 30 min |
| 2 | RaftLog + persistence + tests | 60 min |
| 3–5 | RaftNode: election + AppendEntries + apply loop | 180 min |
| 6 | KV state machine + deduplication | 45 min |
| 7 | Consistent hashing + tests | 45 min |
| 8 | Client library + kvctl CLI | 45 min |
| 9–10 | Chaos test suite | 90 min |
| 11 | Docker Compose + integration test | 45 min |
| **Total** | | **~12 hrs across Months 8–10** |

---

*Previous: [P7 — Chimera Research](../P7_Chimera_Research/README.md) · Next: [P9 — ML Vulnerability Scanner](../P9_ML_Vuln_Scanner/README.md)*
