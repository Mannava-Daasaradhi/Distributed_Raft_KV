package raft

// RaftLog is the replicated log with snapshot support.
//
// Indexing model:
//   - Log indices are 1-based in the paper. We keep a sentinel entry at slot 0
//     of `entries` whose Index/Term equal the snapshot's lastIncluded* values,
//     so `entries[0]` is always a valid "anchor" even after compaction.
//   - A log index `i` lives at slice position `i - lastIncludedIndex`.
//   - Indices <= lastIncludedIndex have been compacted into the snapshot and
//     are no longer materialized.
//
// Log Matching enforcement (truncate-on-conflict, append) lives in appendFromLeader().
type RaftLog struct {
	entries           []Entry
	lastIncludedIndex int
	lastIncludedTerm  int
}

// NewRaftLog returns an empty log anchored at index 0, term 0.
func NewRaftLog() *RaftLog {
	return &RaftLog{
		entries:           []Entry{{Term: 0, Index: 0}},
		lastIncludedIndex: 0,
		lastIncludedTerm:  0,
	}
}

// pos converts an absolute log index to a slice position.
func (l *RaftLog) pos(index int) int { return index - l.lastIncludedIndex }

// LastIndex is the index of the last entry (or lastIncludedIndex if empty).
func (l *RaftLog) LastIndex() int {
	return l.lastIncludedIndex + len(l.entries) - 1
}

// LastTerm is the term of the last entry.
func (l *RaftLog) LastTerm() int {
	return l.entries[len(l.entries)-1].Term
}

// TermAt returns the term of the entry at the given absolute index.
// Returns (term, true) if known, (0, false) if compacted away or out of range.
func (l *RaftLog) TermAt(index int) (int, bool) {
	if index == l.lastIncludedIndex {
		return l.lastIncludedTerm, true
	}
	p := l.pos(index)
	if p < 0 || p >= len(l.entries) {
		return 0, false
	}
	return l.entries[p].Term, true
}

// Slice returns entries with absolute index >= from (used to build AppendEntries).
// Returns a copy so callers can't mutate the log.
func (l *RaftLog) Slice(from int) []Entry {
	p := l.pos(from)
	if p < 1 {
		p = 1 // never include the sentinel
	}
	if p >= len(l.entries) {
		return nil
	}
	out := make([]Entry, len(l.entries)-p)
	copy(out, l.entries[p:])
	return out
}

// AppendLocal appends a command as a new entry at the next index with the given
// term and returns the new entry's index. Used by the leader in Propose().
func (l *RaftLog) AppendLocal(term int, command []byte) int {
	idx := l.LastIndex() + 1
	l.entries = append(l.entries, Entry{Term: term, Index: idx, Command: command})
	return idx
}

// appendFromLeader enforces the Log Matching Property for an AppendEntries RPC
// (Raft paper §5.3 / Figure 2, AppendEntries receiver rules 2–4):
//
//  2. Reject if the log has no entry at prevLogIndex matching prevLogTerm.
//  3. On the first existing entry that conflicts with a new one (same index,
//     different term), delete it and everything after it.
//  4. Append any new entries not already present.
//
// It returns true iff prev matched (entries accepted). Truncation happens only
// at the first real conflict — never on a matching entry — so a delayed or
// duplicate RPC cannot clobber a committed suffix.
func (l *RaftLog) appendFromLeader(prevLogIndex, prevLogTerm int, entries []Entry) (ok bool) {
	// Rule 2: we must hold a matching entry at prevLogIndex, or we can't safely
	// append (Log Matching Property depends on this prefix agreeing).
	if t, exists := l.TermAt(prevLogIndex); !exists || t != prevLogTerm {
		return false
	}

	// Rules 3–4: walk the incoming entries. Skip any that already match (so a
	// delayed/duplicate RPC is a no-op); at the FIRST index whose term differs,
	// truncate from there and append the remainder. Never truncate on a match —
	// that would clobber a committed suffix this RPC simply didn't re-send.
	for i := range entries {
		idx := prevLogIndex + 1 + i
		p := l.pos(idx)
		if p < len(l.entries) {
			if l.entries[p].Term == entries[i].Term {
				continue // identical entry already present
			}
			l.entries = l.entries[:p] // first real conflict: drop it and all after
		}
		l.entries = append(l.entries, entries[i:]...)
		break
	}
	return true
}

// compactTo discards entries up to and including index, recording the snapshot
// anchor. Used by InstallSnapshot and local snapshotting.
func (l *RaftLog) compactTo(index, term int) {
	if index <= l.lastIncludedIndex {
		return
	}
	keepFrom := l.pos(index)
	if keepFrom >= len(l.entries) {
		l.entries = []Entry{{Term: term, Index: index}}
	} else {
		tail := make([]Entry, len(l.entries)-keepFrom)
		copy(tail, l.entries[keepFrom:])
		tail[0] = Entry{Term: term, Index: index}
		l.entries = tail
	}
	l.lastIncludedIndex = index
	l.lastIncludedTerm = term
}
