package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// persistState is the on-disk form of a node's Figure-2 persistent state plus
// its latest snapshot. JSON is used for readability — this is a learning repo;
// a production system would use a compact, checksummed format.
type persistState struct {
	CurrentTerm       int     `json:"current_term"`
	VotedFor          int     `json:"voted_for"`
	Entries           []Entry `json:"entries"`
	LastIncludedIndex int     `json:"last_included_index"`
	LastIncludedTerm  int     `json:"last_included_term"`
	Snapshot          []byte  `json:"snapshot,omitempty"`
}

// Persister durably stores one node's state at <dir>/raft-<id>.json.
type Persister struct {
	path string
}

// NewPersister ensures dir exists and returns a persister for the given node id.
func NewPersister(dir string, id int) (*Persister, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	return &Persister{path: filepath.Join(dir, fmt.Sprintf("raft-%d.json", id))}, nil
}

// Save writes state atomically: marshal → temp file → rename. The rename is the
// commit point, so a crash mid-write never leaves a half-written state file.
func (p *Persister) Save(st persistState) error {
	b, err := json.Marshal(st)
	if err != nil {
		return err
	}
	tmp := p.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, p.path)
}

// Load reads persisted state. ok=false (nil error) means "no prior state" — a
// fresh node. A real error (corrupt/unreadable) is returned separately.
func (p *Persister) Load() (st persistState, ok bool, err error) {
	b, err := os.ReadFile(p.path)
	if errors.Is(err, os.ErrNotExist) {
		return persistState{}, false, nil
	}
	if err != nil {
		return persistState{}, false, err
	}
	if err := json.Unmarshal(b, &st); err != nil {
		return persistState{}, false, err
	}
	return st, true, nil
}
