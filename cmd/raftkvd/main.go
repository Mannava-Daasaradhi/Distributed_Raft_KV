// Command raftkvd runs one Raft + KV node: a Raft RPC listener for peers and an
// HTTP API for clients. Wiring is fully provided; the consensus behavior comes
// from the internal/raft cores you implement.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"raftkv/internal/kv"
	"raftkv/internal/raft"
)

func main() {
	var (
		id        = flag.Int("id", 0, "this node's id (0-based, must match its slot in the cluster)")
		raftAddr  = flag.String("raft", "127.0.0.1:9001", "address to listen on for peer Raft RPCs")
		httpAddr  = flag.String("http", "127.0.0.1:8001", "address to listen on for the client HTTP API")
		peersFlag = flag.String("peers", "", "comma-separated id@host:port of OTHER nodes, e.g. 1@127.0.0.1:9002,2@127.0.0.1:9003")
		dataDir   = flag.String("data", "", "directory for crash-recovery persistence (empty = in-memory)")
		snapEvery = flag.Int("snapshot", 0, "snapshot+compact after this many applied entries (0 = default)")
	)
	flag.Parse()

	peers, err := parsePeers(*peersFlag)
	if err != nil {
		log.Fatalf("bad -peers: %v", err)
	}

	store := kv.NewStore()
	transport := raft.NewTransport()
	node := raft.NewNode(raft.Config{
		ID: *id, Peers: peers,
		StorageDir:        *dataDir,
		SnapshotThreshold: *snapEvery,
	}, store, transport)

	go func() {
		if err := transport.Serve(*raftAddr, node); err != nil {
			log.Fatalf("raft transport: %v", err)
		}
	}()

	cm := newCommitter()
	go cm.drain(node.ApplyCh())

	node.Start()
	log.Printf("node %d: raft=%s http=%s peers=%v", *id, *raftAddr, *httpAddr, peers)

	api := &apiServer{node: node, cm: cm}
	mux := http.NewServeMux()
	mux.HandleFunc("/set", api.handleSet)
	mux.HandleFunc("/delete", api.handleDelete)
	mux.HandleFunc("/get", api.handleGet)
	mux.HandleFunc("/status", api.handleStatus)
	mux.HandleFunc("/health", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(200) })
	log.Fatal(http.ListenAndServe(*httpAddr, mux))
}

func parsePeers(s string) ([]raft.Peer, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	var peers []raft.Peer
	for _, part := range strings.Split(s, ",") {
		at := strings.SplitN(strings.TrimSpace(part), "@", 2)
		if len(at) != 2 {
			return nil, fmt.Errorf("want id@host:port, got %q", part)
		}
		pid, err := strconv.Atoi(at[0])
		if err != nil {
			return nil, fmt.Errorf("bad id in %q: %w", part, err)
		}
		peers = append(peers, raft.Peer{ID: pid, Addr: at[1]})
	}
	return peers, nil
}

// ── commit notifier: fans committed ApplyResults out to HTTP waiters by index ──

type committer struct {
	mu      sync.Mutex
	waiters map[int]chan raft.ApplyResult
}

func newCommitter() *committer {
	return &committer{waiters: make(map[int]chan raft.ApplyResult)}
}

func (c *committer) register(index int) chan raft.ApplyResult {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan raft.ApplyResult, 1)
	c.waiters[index] = ch
	return ch
}

func (c *committer) cancel(index int) {
	c.mu.Lock()
	delete(c.waiters, index)
	c.mu.Unlock()
}

func (c *committer) drain(ch <-chan raft.ApplyResult) {
	for res := range ch {
		c.mu.Lock()
		if w, ok := c.waiters[res.Index]; ok {
			w <- res
			delete(c.waiters, res.Index)
		}
		c.mu.Unlock()
	}
}

// ── HTTP API ──

type apiServer struct {
	node *raft.Node
	cm   *committer
}

type writeReq struct {
	Key      string `json:"key"`
	Value    string `json:"value"`
	ClientID string `json:"client_id"`
	SeqNum   int64  `json:"seq_num"`
}

type apiResp struct {
	Value    string `json:"value,omitempty"`
	Found    bool   `json:"found"`
	Err      string `json:"err,omitempty"`
	LeaderID int    `json:"leader_id"`
}

// proposeAndWait submits a command and blocks until it commits (or times out).
func (s *apiServer) proposeAndWait(w http.ResponseWriter, cmd kv.Command) {
	index, _, isLeader := s.node.Propose(kv.EncodeCommand(cmd))
	if !isLeader {
		writeJSON(w, http.StatusMisdirectedRequest, apiResp{Err: "not_leader", LeaderID: s.node.LeaderID()})
		return
	}
	ch := s.cm.register(index)
	select {
	case res := <-ch:
		r := kv.DecodeResult(res.Result)
		writeJSON(w, http.StatusOK, apiResp{Value: r.Value, Found: r.Found, Err: r.Err, LeaderID: s.node.LeaderID()})
	case <-time.After(2 * time.Second):
		s.cm.cancel(index)
		writeJSON(w, http.StatusServiceUnavailable, apiResp{Err: "commit_timeout", LeaderID: s.node.LeaderID()})
	}
}

func (s *apiServer) handleSet(w http.ResponseWriter, r *http.Request) {
	var req writeReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, apiResp{Err: "bad_json"})
		return
	}
	s.proposeAndWait(w, kv.Command{Op: "SET", Key: req.Key, Value: req.Value, ClientID: req.ClientID, SeqNum: req.SeqNum})
}

func (s *apiServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	var req writeReq
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, apiResp{Err: "bad_json"})
		return
	}
	s.proposeAndWait(w, kv.Command{Op: "DELETE", Key: req.Key, ClientID: req.ClientID, SeqNum: req.SeqNum})
}

// handleGet routes reads through the log for linearizability (paper §8).
func (s *apiServer) handleGet(w http.ResponseWriter, r *http.Request) {
	key := r.URL.Query().Get("key")
	s.proposeAndWait(w, kv.Command{Op: "GET", Key: key})
}

func (s *apiServer) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.node.GetStatus())
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
