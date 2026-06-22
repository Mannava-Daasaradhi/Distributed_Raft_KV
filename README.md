# Distributed Raft KV

[![CI](https://github.com/Mannava-Daasaradhi/Distributed_Raft_KV/actions/workflows/ci.yml/badge.svg)](https://github.com/Mannava-Daasaradhi/Distributed_Raft_KV/actions/workflows/ci.yml)
[![Go Reference](https://img.shields.io/badge/go-1.26-00ADD8?logo=go&logoColor=white)](https://go.dev/)
[![Go Report Card](https://goreportcard.com/badge/github.com/Mannava-Daasaradhi/Distributed_Raft_KV)](https://goreportcard.com/report/github.com/Mannava-Daasaradhi/Distributed_Raft_KV)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

A from-scratch implementation of the [Raft consensus algorithm](https://raft.github.io/raft.pdf)
in Go, driving a replicated, linearizable key–value store. Leader election, log
replication, log compaction via snapshots, crash-recovery persistence, and a
client library with automatic leader discovery — packaged as a 5-node Docker
cluster with a chaos test for the headline guarantee.

> **Headline guarantee:** kill the leader of a 5-node cluster and a new leader is
> elected in **under 2 seconds** with **zero committed-data loss**. In the test
> suite, measured failover is **160–410 ms**.

---

## Contents

- [Quickstart](#quickstart)
- [Features](#features)
- [Architecture](#architecture)
- [How it works](#how-it-works)
- [HTTP API](#http-api)
- [Project layout](#project-layout)
- [Testing](#testing)
- [Design decisions](#design-decisions)
- [Limitations & non-goals](#limitations--non-goals)
- [References](#references)

## Quickstart

### One-command demo — watch the leader crash and the cluster heal

No Docker required (just Go + `curl`). This boots a real 5-node cluster, commits a
write, **`kill -9`s the leader**, and proves a new leader is elected in well under
two seconds with the data fully intact:

<p align="center">
  <img src="docs/demo.svg" width="680"
       alt="Live demo: a 5-node Raft cluster elects a leader, the leader is killed with kill -9, a new leader is elected in under 2 seconds, and the committed write survives the failover">
</p>

Run it yourself (needs only Go + `curl`):

```bash
make demo        # or: bash scripts/demo.sh
```

<details>
<summary>Full text output</summary>

```text
Distributed_Raft_KV — live failover demo

1. Booting a 5-node cluster…
────────────────────────────────────────────────────────
  node   role        http
  node0  FOLLOWER    :8001
  node1  FOLLOWER    :8002
  node2  FOLLOWER    :8003
  node3  LEADER      :8004  ◀
  node4  FOLLOWER    :8005
────────────────────────────────────────────────────────
Elected node3 as leader.

2. SET founder="ada lovelace" via node3…
   GET founder → "ada lovelace"

3. kill -9 the leader (node3) and time re-election…
────────────────────────────────────────────────────────
  node   role        http
  node0  LEADER      :8001  ◀
  node1  FOLLOWER    :8002
  node2  FOLLOWER    :8003
  node3  DOWN
  node4  FOLLOWER    :8005
────────────────────────────────────────────────────────
New leader node0 elected in 386 ms  ✔  (Done_When: < 2000 ms)

4. GET founder from the NEW leader (node0)…
   GET founder → "ada lovelace"

PASS — write committed before the crash survived leader failover.
```

</details>

### Run the 5-node cluster (Docker)

```bash
make up                       # build image, start 5 nodes (HTTP on :8001–:8005)
go run ./cmd/raftctl status   # expect exactly one LEADER, four FOLLOWERs

go run ./cmd/raftctl set hello world
go run ./cmd/raftctl get hello          # -> world

docker kill deploy-node0-1              # kill whichever node is leader
go run ./cmd/raftctl status             # a different node is LEADER within ~2s
go run ./cmd/raftctl get hello          # -> world  (data survived failover)

make down
```

### Run a node directly

```bash
go run ./cmd/raftkvd \
  -id 0 -raft 127.0.0.1:9001 -http 127.0.0.1:8001 \
  -peers 1@127.0.0.1:9002,2@127.0.0.1:9003 \
  -data ./data/node0          # optional: enable crash-recovery persistence
```

## Features

| Capability | Paper | Status |
|---|---|---|
| Leader election (randomized timeouts, RequestVote) | §5.2 | ✅ |
| Log replication + heartbeats (AppendEntries) | §5.3 | ✅ |
| Election restriction / up-to-date vote check | §5.4.1 | ✅ |
| Current-term commit rule (Figure 8 safety) | §5.4.2 | ✅ |
| Fast log backtracking on conflict | §5.3 | ✅ |
| Snapshotting + log compaction (InstallSnapshot) | §7 | ✅ |
| Linearizable reads & exactly-once client sessions | §8 | ✅ |
| Crash-recovery persistence (term / vote / log / snapshot) | §5.3 | ✅ |
| Consistent hashing with virtual nodes | — | ✅ |
| Client library with leader tracking + retry | — | ✅ |

## Architecture

```
        ┌──────────────────────── raftkvd (one per node) ───────────────────────┐
        │                                                                        │
 client │   HTTP API            Raft node                 KV state machine       │
 ───────┼─▶ /set /get  ──────▶  Propose() ──┐         ┌─▶ Apply(cmd) (dedup §8)  │
 raftctl │  /delete             │            │ commit  │                          │
 /client │  /status             │  election  │ ──────▶ │   in-memory map          │
   lib   │  /health             │  replicate │         └─────────┬────────────────┘
        │                       │  commit    │                   │ snapshot        │
        │                       └─────┬──────┘                   ▼                 │
        │                             │  AppendEntries /     persistence (disk):   │
        │                             │  RequestVote /       term · vote · log ·   │
        │                             │  InstallSnapshot     snapshot (atomic)     │
        └─────────────────────────────┼──────────────────────────────────────────┘
                                       │  net/rpc
                ┌──────────────────────┼──────────────────────┐
                ▼                      ▼                      ▼
           follower               follower      ...      follower      (× 4)
```

- **`internal/raft`** — the consensus core: node state machine, replicated log
  with snapshot support, `net/rpc` transport, and disk persistence.
- **`internal/kv`** — the application state machine: a key–value map with
  client-session deduplication for exactly-once semantics.
- **`internal/hashring`** — consistent hashing with virtual nodes.
- **`cmd/raftkvd`** — the node daemon (Raft RPC + HTTP API + graceful shutdown).
- **`cmd/raftctl`** / **`client`** — CLI and Go client library with leader tracking.

## How it works

**Election.** Each node runs a randomized election timer (150–300 ms). On
timeout a follower becomes a candidate, increments its term, votes for itself,
and requests votes. A candidate that wins a majority becomes leader and sends
heartbeats every 50 ms; randomized timeouts make split votes rare and
self-correcting.

**Replication & commit.** Clients submit commands to the leader, which appends
them to its log and replicates via `AppendEntries`. An entry commits once it is
stored on a majority — but a leader only commits entries **from its own term**
directly (§5.4.2); older entries commit transitively. This is the subtle rule
that prevents the Figure-8 anomaly where a committed entry could otherwise be
overwritten.

**Log matching.** `AppendEntries` carries `(prevLogIndex, prevLogTerm)`. A
follower rejects if that slot doesn't match, and truncates **only at the first
genuinely conflicting entry** — never on a matching one — so a delayed or
duplicate RPC can't clobber a committed suffix.

**Snapshots.** Once enough entries are applied, a node snapshots its state
machine and compacts the log. A leader that has compacted past a follower's
next index ships the snapshot via `InstallSnapshot` instead of replaying entries.

**Persistence.** Term, vote, log, and the latest snapshot are written to disk
(atomic temp-file + rename) on every change, so a crashed node recovers without
violating safety.

**Linearizable KV.** Reads are routed through the log so they observe a
consistent prefix. Writes carry a `(clientID, seqNum)`; the state machine caches
the last result per client, making retries after a leader change idempotent
(exactly-once, §8).

A deeper walk-through lives in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## HTTP API

Each node serves a small JSON API (writes must hit the leader; non-leaders reply
`421` with a `leader_id` hint, which the client follows automatically).

| Method | Path | Body / Query | Result |
|---|---|---|---|
| `POST` | `/set` | `{key, value, client_id, seq_num}` | `{value, found}` |
| `POST` | `/delete` | `{key, client_id, seq_num}` | `{found}` |
| `GET` | `/get?key=…` | — | `{value, found}` |
| `GET` | `/status` | — | role, term, log length, commit index |
| `GET` | `/health` | — | `200 OK` |

## Project layout

```
cmd/
  raftkvd/        node daemon: Raft RPC + HTTP API + graceful shutdown
  raftctl/        CLI: status / set / get / delete
internal/
  raft/           consensus core (node, log, transport, persistence, snapshots)
  kv/             key–value state machine with client-session dedup
  hashring/       consistent hashing with virtual nodes
client/           Go client library with leader tracking + retry
deploy/           Dockerfile + 5-node docker-compose
docs/             architecture notes
```

## Testing

```bash
make test     # all tests
make race     # under the race detector
make cover    # coverage report
```

The suite covers leader election and Election Safety, the Log Matching property
(including the duplicate-AppendEntries clobber case), end-to-end leader failover
with data preservation, snapshot compaction and install, crash-recovery
persistence, the KV dedup semantics, and the consistent-hash ring's
minimal-rehash property. CI runs `gofmt`, `go vet`, `go build`, and
`go test -race` with coverage on every push.

## Design decisions

- **`net/rpc` over gRPC** — keeps the focus on the algorithm and the dependency
  graph at zero; the transport is a thin, swappable layer.
- **A single mutex per node.** Raft's state transitions are easier to reason
  about (and to keep correct) under one lock than under fine-grained locking;
  RPCs are always issued off-lock to avoid deadlock.
- **JSON for persistence and the wire.** Readable and debuggable; a production
  system would swap in a compact, checksummed codec behind the same interface.
- **Reads through the log.** The simplest correct path to linearizable reads.
  The ReadIndex/lease optimization is a deliberate follow-up (see below).

## Limitations & non-goals

This is an educational, single-Raft-group implementation. Honestly scoped, the
following are **not** implemented:

- **Cluster membership changes** (§6 joint consensus). The membership is static.
- **ReadIndex / lease-based reads.** Reads are linearizable but go through the
  log (an extra round-trip) rather than the optimized read path.
- **Sharding across multiple Raft groups.** The consistent-hash ring is present
  and tested, but the cluster runs a single group.
- **A production wire/storage format**, TLS, or auth.
- **The full MIT 6.5840 test battery** (aggressive network partitions, thousands
  of concurrent clients). The included tests cover the core guarantees, not that
  exhaustive adversarial surface.

## References

- Diego Ongaro and John Ousterhout, *In Search of an Understandable Consensus
  Algorithm (Extended Version)* — the Raft paper.
- MIT 6.5840 (formerly 6.824), *Distributed Systems*.

## License

[MIT](LICENSE) © Mannava Daasaradhi
