# Architecture

This document explains how the pieces fit together and why. For the user-facing
overview see the [README](../README.md).

## Components

| Package | Responsibility |
|---|---|
| `internal/raft` | Consensus: node state machine, replicated log, transport, persistence, snapshots. |
| `internal/kv` | The replicated state machine: a KV map with client-session dedup. |
| `internal/hashring` | Consistent hashing with virtual nodes. |
| `client` | Client library: leader discovery, redirect-following, retry, per-client sequence numbers. |
| `cmd/raftkvd` | Node daemon: wires Raft + KV + transport + HTTP, handles graceful shutdown. |
| `cmd/raftctl` | Thin CLI over the client library. |

The Raft layer is deliberately decoupled from the application: it only sees
opaque `[]byte` commands and a `StateMachine` interface (`Apply`, `Snapshot`,
`Restore`). The KV store is one implementation; anything satisfying that
interface could be replicated instead.

## The write path

```
client ──POST /set──▶ leader.raftkvd
                        │
                        │ 1. Propose(cmd): append to local log, persist
                        │ 2. replicate via AppendEntries to followers
                        │ 3. once a majority store entry N, and N is current-term,
                        │    commitIndex advances to N            (§5.3, §5.4.2)
                        │ 4. apply loop applies entry N to the KV store,
                        │    publishes the result on applyCh
                        │ 5. HTTP handler (waiting on index N) returns the result
                        ▼
client ◀── {value, found} ──┘
```

If the contacted node is not the leader, it replies `421 Misdirected Request`
with a `leader_id` hint; the client retries against that node. A write that does
not commit within the handler's timeout returns `503`, and the client retries —
safe because of session dedup (below).

## RPCs

All three are Figure-2/Figure-13 RPCs carried over `net/rpc`.

- **RequestVote** `(term, candidateId, lastLogIndex, lastLogTerm)` → `(term, voteGranted)`.
  Granted iff the candidate's term is current, we haven't voted for someone else
  this term, and the candidate's log is at least as up-to-date as ours (§5.4.1).
- **AppendEntries** `(term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit)`
  → `(term, success, conflictIndex, conflictTerm)`. Empty `entries` is a
  heartbeat. On mismatch the follower returns conflict hints so the leader can
  skip an entire conflicting term per round-trip instead of decrementing by one.
- **InstallSnapshot** `(term, leaderId, lastIncludedIndex, lastIncludedTerm, data)`
  → `(term)`. Used when the leader has compacted past a follower's next index.

## Concurrency model

Each node is guarded by a **single mutex**. Two background goroutines drive it:

- the **election loop** (10 ms tick) — starts an election on timeout, or paces
  heartbeats (50 ms) while leader;
- the **apply loop** (5 ms tick) — applies committed entries to the state machine
  and triggers snapshots.

The invariant that keeps this deadlock-free and race-free: **RPCs are never sent
while holding the lock.** A handler snapshots the state it needs under the lock,
releases it, performs the network call, then re-acquires the lock to process the
reply — re-checking term and role first, because the world may have moved on.
The whole suite passes under `go test -race`.

## Persistence

When a node is started with a storage directory, its Figure-2 persistent state —
`currentTerm`, `votedFor`, the log, and the latest snapshot — is written on every
change via `persist()`. Writes are **atomic**: marshal to a temp file, then
`rename` over the target, so a crash mid-write never yields a half-written state.
On restart `NewNode` reloads this state and fast-forwards `commitIndex` /
`lastApplied` to the snapshot point. Heartbeats (empty AppendEntries) intentionally
do not touch disk.

## Snapshots & compaction

The apply loop calls `maybeSnapshot()` after applying entries. Once `lastApplied`
has advanced `SnapshotThreshold` entries beyond the last snapshot, the node asks
the state machine for a snapshot, records it, and compacts the log up to that
point. The log keeps a sentinel entry at the snapshot boundary so index math
(`pos = index − lastIncludedIndex`) stays valid after compaction.

## Safety invariants (§5)

The implementation is structured to maintain the five Raft guarantees:

1. **Election Safety** — at most one leader per term (a node votes once per term).
2. **Leader Append-Only** — a leader never overwrites or deletes its own entries.
3. **Log Matching** — identical `(index, term)` ⇒ identical prefixes
   (enforced in `RaftLog.appendFromLeader`).
4. **Leader Completeness** — a committed entry is present in every future leader
   (enforced by the up-to-date vote restriction, §5.4.1).
5. **State Machine Safety** — no two nodes apply different commands at the same
   index (a consequence of 1–4 plus the current-term commit rule, §5.4.2).

## Failure scenarios

- **Leader crash** — followers stop hearing heartbeats, time out, and elect a new
  leader (measured 160–410 ms in the chaos test). Committed entries survive
  because a new leader must have them (Leader Completeness).
- **Minority partition** — the majority side keeps serving; the minority cannot
  elect a leader (no quorum) and rejoins later, catching up via AppendEntries or
  InstallSnapshot.
- **Slow / lagging follower** — the leader backs up `nextIndex` using conflict
  hints, or ships a snapshot if the needed entries were compacted away.
