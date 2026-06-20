# Reading map — paper § → stub → test

Gate (do just before, not all up front): **Raft paper** (Ongaro & Ousterhout,
*In Search of an Understandable Consensus Algorithm*, extended version) + **MIT
6.5840** Lab 3 (you hold the concurrency half from tcp-stack's event loop).
Keep **Figure 2** open the whole time — it is the spec.

Implement in this order. Each row: read → fill the stub → turn the test green.

| # | Read | Implement (file) | Turns green |
|---|---|---|---|
| 0 | — (warm-up) | `Ring.Add/Remove/Get` (`internal/hashring/ring.go`) | `hashring -run Ring` |
| 1 | §5.3, Fig 2 AppendEntries receiver rules 2–4 | `RaftLog.appendFromLeader` (`log.go`) | `raft -run AppendFromLeader` |
| 2 | §5.2, Fig 2 Candidate rules; §5.4.1 up-to-date check | `startElection`, `HandleRequestVote` (`node.go`) | `raft -run Election` |
| 3 | §5.3, Fig 2 Leader rules | `sendHeartbeats`/replication, `Propose` (`node.go`) | (replication half of Chaos) |
| 4 | §5.3 commit rule + §5.4.2 current-term restriction | `advanceCommitIndex` (`node.go`) | commit advances |
| 5 | §5.3, Fig 2 AppendEntries receiver (full) | `HandleAppendEntries` (`node.go`) | followers apply |
| 6 | §8 (linearizable semantics, client sessions) | `kv.Store.Apply` dedup | data preserved |
| 7 | §7, Fig 13 | `HandleInstallSnapshot` + snapshot trigger | log compaction |
| 8 | §8 (read index) | linearizable GET (already routed through log) | `raft -run Chaos` |

## The §5 invariants — hold these in your head while coding

1. **Election Safety** — ≤ 1 leader per term.
2. **Leader Append-Only** — a leader never overwrites/deletes its own entries.
3. **Log Matching** — same index+term ⇒ identical entries up to that index.
4. **Leader Completeness** — a committed entry is present in all future leaders.
5. **State Machine Safety** — no two servers apply different commands at the same index.

If a test fails, name which invariant broke before you change code. That habit is
half of what 6.5840 is teaching.

## Things you must be able to explain (README §8) — the rule-#5 finish line

Write the blog post answering these in your own words; if you can't, you don't
own it yet: why randomized election timeouts; why the current-term commit
restriction exists (the §5.4.2 figure-8 scenario); what "linearizable read" means
and how Raft provides it; why log compaction needs InstallSnapshot rather than
just AppendEntries.
