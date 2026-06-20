// Package kv is the state machine driven by committed Raft entries.
package kv

import (
	"encoding/json"
	"sync"
)

// Command is the serialized form placed in a Raft log entry. The Raft layer
// treats it as opaque bytes; only this package interprets it.
type Command struct {
	Op       string `json:"op"` // "SET" | "GET" | "DELETE"
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID string `json:"client_id,omitempty"`
	SeqNum   int64  `json:"seq_num,omitempty"`
}

// Result is the serialized outcome returned by Apply.
type Result struct {
	Value string `json:"value,omitempty"`
	Found bool   `json:"found"`
	Err   string `json:"err,omitempty"`
}

func EncodeCommand(c Command) []byte { b, _ := json.Marshal(c); return b }
func DecodeResult(b []byte) Result   { var r Result; _ = json.Unmarshal(b, &r); return r }

type session struct {
	SeqNum int64  `json:"seq_num"`
	Result Result `json:"result"`
}

// Store is an in-memory KV map with client-session dedup (Raft paper §8).
type Store struct {
	mu       sync.Mutex
	data     map[string]string
	sessions map[string]session // clientID -> last applied (seqNum,result)
}

func NewStore() *Store {
	return &Store{
		data:     make(map[string]string),
		sessions: make(map[string]session),
	}
}

// Apply executes one committed command. It MUST be deterministic and idempotent
// across retries of the same (ClientID, SeqNum).
//
// TODO(you): implement linearizable-semantics dedup per paper §8:
//   - If sessions[ClientID].SeqNum == cmd.SeqNum, return the cached result
//     (a duplicate delivered after the client retried) — do NOT re-apply.
//   - Otherwise apply SET/GET/DELETE to data, cache the result in sessions, and
//     return it.
// GETs with no ClientID are linearizable reads routed through the log and need
// no dedup. This is the one piece of "core" in the state machine — the README
// §4 reference shows the shape, but type it from the paragraph above first.
func (s *Store) Apply(command []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	var cmd Command
	if err := json.Unmarshal(command, &cmd); err != nil {
		r := Result{Err: "bad command"}
		b, _ := json.Marshal(r)
		return b
	}
	// TODO(you): implement dedup + apply. Stub returns an empty result so the
	// project compiles and the apply loop runs.
	r := Result{}
	b, _ := json.Marshal(r)
	return b
}

// Get reads a key directly, bypassing Raft. Used by tests and (once you
// implement Apply) by the linearizable GET path after the read commits.
func (s *Store) Get(key string) (string, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	v, ok := s.data[key]
	return v, ok
}

// snapshot is the serialized full state (data + sessions).
type snapshot struct {
	Data     map[string]string  `json:"data"`
	Sessions map[string]session `json:"sessions"`
}

// Snapshot serializes the full state for log compaction. (Provided.)
func (s *Store) Snapshot() []byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := snapshot{Data: s.data, Sessions: s.sessions}
	b, _ := json.Marshal(snap)
	return b
}

// Restore replaces state from a snapshot. (Provided.)
func (s *Store) Restore(b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var snap snapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return
	}
	if snap.Data != nil {
		s.data = snap.Data
	}
	if snap.Sessions != nil {
		s.sessions = snap.Sessions
	}
}
