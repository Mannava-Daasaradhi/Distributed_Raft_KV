# Scaffold — what's built, what's yours

This repo was scaffolded so you never fight plumbing while learning Raft. Per the
Learning OS **rule #2** (*type the cores yourself*), every consensus-critical
function is a `TODO(you)` stub. The README is the **answer key** — implement from
the Ongaro–Ousterhout paper + the §5 invariants first, then diff.

## Built for you (don't reimplement — it's glue)

| Area | File | What it gives you |
|---|---|---|
| Module + tasks | `go.mod`, `Makefile`, `.gitignore` | `make build/test/race/up/down/status` |
| RPC payloads | `internal/raft/types.go` | Figure 2 / Figure 13 structs, `Role` |
| Log storage | `internal/raft/log.go` | snapshot-aware indexing, accessors, `AppendLocal`, `compactTo` |
| Node skeleton | `internal/raft/node.go` | struct (all Figure-2 fields), constructor, election ticker, apply loop, status |
| Transport | `internal/raft/transport.go` | net/rpc server + dial-cache client, `Send*` helpers |
| State machine | `internal/kv/store.go` | command/result codec, snapshot/restore, `Get` |
| Hash ring | `internal/hashring/ring.go` | ring struct, hashing, `Members` |
| Client | `client/client.go` | leader tracking, redirect-follow, retry, per-client seq |
| Daemon | `cmd/raftkvd` | flags, HTTP API, commit→waiter fan-out |
| CLI | `cmd/raftctl` | `status / set / get / delete` |
| Cluster | `deploy/Dockerfile`, `deploy/docker-compose.yml` | 5-node `docker compose up` |
| Tests | `internal/**/_test.go` | your spec, red until you implement |

## Yours to type (the cores)

All in `internal/raft/node.go` and `internal/raft/log.go`, plus two small ones:

- `startElection`, `sendHeartbeats`/replication, `advanceCommitIndex`
- `HandleRequestVote`, `HandleAppendEntries`, `HandleInstallSnapshot`, `Propose`
- `RaftLog.appendFromLeader` (Log Matching)
- `kv.Store.Apply` (client-session dedup, paper §8)
- `hashring.Ring.Add/Remove/Get`

## How to work it (red → green)

```bash
make test          # everything red — that's the spec
go test ./internal/hashring -run Ring -v     # 1. easiest core, no networking
go test ./internal/raft -run AppendFromLeader -v   # 2. pure log matching
go test ./internal/raft -run Election -v     # 3. RequestVote + counting
go test ./internal/raft -run Chaos -v        # 4. capstone = Done_When
make race          # run often — Raft is concurrent
```

Then the real finish line (rule #5): `docker compose up`, `raftctl status` shows
one leader, `raftctl set k v`, `docker kill` the leader, `raftctl get k` still
returns `v`. Order of implementation and paper sections: see `READING_MAP.md`.

## Anki (rule #3)

Make a card from every bug *you* hit here — not from the paper. The classic ones
are pre-seeded as failing assertions (e.g. "don't truncate matching entries on a
duplicate AppendEntries"). When one bites you, that's a card.

## Completeness & scope (be honest if you show this off)

**Implemented & tested:** leader election, log replication (with fast backup),
the commit rules incl. the §5.4.2 current-term restriction, log matching,
client-session dedup (§8), **disk persistence / crash recovery** (Figure-2
persistent state, atomic write+rename), **snapshotting + log compaction** (§7,
triggered by `SnapshotThreshold`), consistent hashing. `go test ./...` green.

**Deliberately NOT included** (outside this project's README scope — don't claim them):
- **Cluster membership changes** (§6 joint consensus / single-server changes). The
  cluster is static; add config-entry handling if you want dynamic membership.
- **ReadIndex / lease reads.** Linearizable reads here go through the log (correct,
  just an extra round-trip). The §8 ReadIndex optimization is a follow-up.
- **6.5840-grade test rigor.** Tests cover the happy paths + one failover + crash
  recovery + compaction — not the full unreliable-network / concurrent-client
  battery. Passing these ≠ passing the MIT labs.
- **Race-detector run** (needs cgo/gcc on this box).
