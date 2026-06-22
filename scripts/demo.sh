#!/usr/bin/env bash
# demo.sh — bring up a local 5-node Raft cluster, prove linearizable writes
# survive a leader crash, and verify the Definition of Done live:
#
#   1. `docker compose up` equivalent → 5 nodes, exactly one LEADER
#   2. kill -9 the leader            → a new leader is elected in < 2s
#   3. GET a key written before the crash → value is intact
#
# Needs only Go + curl (no Docker). Run from the repo root:  bash scripts/demo.sh
set -euo pipefail

N=5
BIN="bin/raftkvd"
DATA="$(mktemp -d)"
PIDS=()
RAFT_BASE=9001
HTTP_BASE=8001

c_reset=$'\033[0m'; c_dim=$'\033[2m'; c_grn=$'\033[32m'; c_yel=$'\033[33m'; c_cyn=$'\033[36m'; c_bold=$'\033[1m'
say() { printf '%b\n' "$*"; }
hr()  { printf '%s\n' "────────────────────────────────────────────────────────"; }

cleanup() {
  for pid in "${PIDS[@]:-}"; do kill -9 "$pid" 2>/dev/null || true; done
  rm -rf "$DATA" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

http_port() { echo $((HTTP_BASE + $1)); }
raft_port() { echo $((RAFT_BASE + $1)); }

# peers_for i → "j@127.0.0.1:<raft_j>,..." for every j != i
peers_for() {
  local self=$1 out="" j
  for ((j=0; j<N; j++)); do
    [ "$j" -eq "$self" ] && continue
    out+="${j}@127.0.0.1:$(raft_port "$j"),"
  done
  echo "${out%,}"
}

# role_of i → LEADER/FOLLOWER/CANDIDATE/"" (empty if the node is unreachable)
role_of() {
  curl -fs --max-time 1 "http://127.0.0.1:$(http_port "$1")/status" 2>/dev/null \
    | sed -n 's/.*"Role":"\([A-Z]*\)".*/\1/p'
}

# find_leader → id of the current leader, or empty. Skips ids in $1 (dead set).
find_leader() {
  local dead="${1:-}" i r
  for ((i=0; i<N; i++)); do
    case " $dead " in *" $i "*) continue;; esac
    r="$(role_of "$i" || true)"
    [ "$r" = "LEADER" ] && { echo "$i"; return 0; }
  done
  return 1
}

wait_for_leader() { # wait_for_leader <timeout_s> <dead_set> → echoes leader id
  local timeout=$1 dead="${2:-}" deadline leader
  deadline=$(awk "BEGIN{print systime()+$timeout}")
  while :; do
    if leader="$(find_leader "$dead")"; then echo "$leader"; return 0; fi
    awk "BEGIN{exit !(systime() > $deadline)}" && return 1
    sleep 0.05
  done
}

print_cluster() { # print_cluster <dead_set>
  local dead="${1:-}" i r row
  hr
  printf '%b\n' "${c_dim}  node   role        http${c_reset}"
  for ((i=0; i<N; i++)); do
    case " $dead " in *" $i "*) printf '%b\n' "  node${i}  ${c_dim}DOWN${c_reset}"; continue;; esac
    r="$(role_of "$i" || true)"; [ -z "$r" ] && r="(starting)"
    # Pad the plain text first so columns line up, then colorize the whole row.
    row="$(printf '  node%d  %-10s  :%d' "$i" "$r" "$(http_port "$i")")"
    if [ "$r" = "LEADER" ]; then printf '%b\n' "${c_grn}${c_bold}${row}  ◀${c_reset}"
    else printf '%s\n' "$row"; fi
  done
  hr
}

# ── build ───────────────────────────────────────────────────────────────────
say "${c_cyn}${c_bold}Distributed_Raft_KV — live failover demo${c_reset}"
[ -x "$BIN" ] || { say "${c_dim}building $BIN…${c_reset}"; go build -o "$BIN" ./cmd/raftkvd; }

# ── 1. boot a 5-node cluster ──────────────────────────────────────────────────
say "\n${c_yel}1.${c_reset} Booting a ${N}-node cluster (data in $DATA)…"
for ((i=0; i<N; i++)); do
  "$BIN" -id="$i" \
    -raft="127.0.0.1:$(raft_port "$i")" \
    -http="127.0.0.1:$(http_port "$i")" \
    -peers="$(peers_for "$i")" \
    -data="$DATA/n$i" >"$DATA/n$i.log" 2>&1 &
  PIDS[$i]=$!
  disown "${PIDS[$i]}" 2>/dev/null || true   # don't let bash print "Killed" on crash
done

leader="$(wait_for_leader 5 || true)"
[ -z "${leader:-}" ] && { say "${c_dim}no leader within 5s — see $DATA/*.log${c_reset}"; exit 1; }
print_cluster
say "Elected ${c_grn}${c_bold}node${leader}${c_reset} as leader."

# ── 2. linearizable write through the leader ──────────────────────────────────
say "\n${c_yel}2.${c_reset} SET founder=\"ada lovelace\" via node${leader}…"
curl -fs -X POST "http://127.0.0.1:$(http_port "$leader")/set" \
  -d '{"key":"founder","value":"ada lovelace","client_id":"demo","seq_num":1}' >/dev/null
got="$(curl -fs "http://127.0.0.1:$(http_port "$leader")/get?key=founder" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')"
say "   GET founder → ${c_grn}\"$got\"${c_reset}"
[ "$got" = "ada lovelace" ] || { say "write not visible — abort"; exit 1; }

# ── 3. kill -9 the leader, time the failover ──────────────────────────────────
say "\n${c_yel}3.${c_reset} ${c_bold}kill -9${c_reset} the leader (node${leader}) and time re-election…"
kill -9 "${PIDS[$leader]}" 2>/dev/null || true
start_ns=$(date +%s.%N)
new_leader="$(wait_for_leader 5 "$leader" || true)"
end_ns=$(date +%s.%N)
[ -z "${new_leader:-}" ] && { say "no new leader within 5s — FAIL"; exit 1; }
elapsed=$(awk "BEGIN{printf \"%.0f\", ($end_ns-$start_ns)*1000}")
print_cluster "$leader"
verdict="$c_grn✔$c_reset"; awk "BEGIN{exit !($elapsed < 2000)}" || verdict="$c_yel(slower than 2s)$c_reset"
say "New leader ${c_grn}${c_bold}node${new_leader}${c_reset} elected in ${c_bold}${elapsed} ms${c_reset}  ${verdict}  ${c_dim}(Done_When: < 2000 ms)${c_reset}"

# ── 4. data survived the crash ────────────────────────────────────────────────
say "\n${c_yel}4.${c_reset} GET founder from the NEW leader (node${new_leader})…"
got2="$(curl -fs "http://127.0.0.1:$(http_port "$new_leader")/get?key=founder" | sed -n 's/.*"value":"\([^"]*\)".*/\1/p')"
say "   GET founder → ${c_grn}\"$got2\"${c_reset}"
[ "$got2" = "ada lovelace" ] \
  && say "\n${c_grn}${c_bold}PASS${c_reset} — write committed before the crash survived leader failover." \
  || { say "\n${c_bold}FAIL${c_reset} — data lost across failover."; exit 1; }
