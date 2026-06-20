package raft

import (
	"errors"
	"net"
	"net/rpc"
	"sync"
	"time"
)

// Transport is the net/rpc-based peer communication layer. Fully provided —
// you should not need to touch this to implement the cores. It exposes blocking
// Send* helpers (call them from goroutines) and serves inbound RPCs by
// delegating to a Node's Handle* methods.
type Transport struct {
	mu      sync.Mutex
	clients map[string]*rpc.Client // addr -> cached client
	timeout time.Duration
}

func NewTransport() *Transport {
	return &Transport{
		clients: make(map[string]*rpc.Client),
		timeout: 1 * time.Second,
	}
}

// rpcServer adapts a *Node to the net/rpc method signature
// (func(args, *reply) error) under the service name "Raft".
type rpcServer struct{ n *Node }

func (s *rpcServer) RequestVote(args *RequestVoteArgs, reply *RequestVoteReply) error {
	s.n.HandleRequestVote(args, reply)
	return nil
}

func (s *rpcServer) AppendEntries(args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	s.n.HandleAppendEntries(args, reply)
	return nil
}

func (s *rpcServer) InstallSnapshot(args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	s.n.HandleInstallSnapshot(args, reply)
	return nil
}

// Serve registers the node and accepts inbound RPC connections on addr.
// Blocks until the listener errors; run it in a goroutine.
func (t *Transport) Serve(addr string, n *Node) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return t.ServeListener(ln, n)
}

// ServeListener serves RPCs on an already-bound listener. Useful for tests that
// want an ephemeral port (Listen on 127.0.0.1:0, read ln.Addr(), then serve).
func (t *Transport) ServeListener(ln net.Listener, n *Node) error {
	srv := rpc.NewServer()
	if err := srv.RegisterName("Raft", &rpcServer{n: n}); err != nil {
		return err
	}
	for {
		conn, err := ln.Accept()
		if err != nil {
			return err
		}
		go srv.ServeConn(conn)
	}
}

func (t *Transport) dial(addr string) (*rpc.Client, error) {
	t.mu.Lock()
	c, ok := t.clients[addr]
	t.mu.Unlock()
	if ok {
		return c, nil
	}
	conn, err := net.DialTimeout("tcp", addr, t.timeout)
	if err != nil {
		return nil, err
	}
	client := rpc.NewClient(conn)
	t.mu.Lock()
	t.clients[addr] = client
	t.mu.Unlock()
	return client, nil
}

func (t *Transport) drop(addr string) {
	t.mu.Lock()
	if c, ok := t.clients[addr]; ok {
		c.Close()
		delete(t.clients, addr)
	}
	t.mu.Unlock()
}

// call invokes method on addr, reconnecting once on a broken connection.
func (t *Transport) call(addr, method string, args, reply any) error {
	client, err := t.dial(addr)
	if err != nil {
		return err
	}
	err = client.Call(method, args, reply)
	if errors.Is(err, rpc.ErrShutdown) || isNetClosed(err) {
		t.drop(addr)
		client, err = t.dial(addr)
		if err != nil {
			return err
		}
		err = client.Call(method, args, reply)
	}
	return err
}

func isNetClosed(err error) bool {
	if err == nil {
		return false
	}
	var ne net.Error
	return errors.As(err, &ne) || errors.Is(err, net.ErrClosed)
}

// SendRequestVote sends a RequestVote RPC to the peer at addr.
func (t *Transport) SendRequestVote(addr string, args *RequestVoteArgs, reply *RequestVoteReply) error {
	return t.call(addr, "Raft.RequestVote", args, reply)
}

// SendAppendEntries sends an AppendEntries RPC to the peer at addr.
func (t *Transport) SendAppendEntries(addr string, args *AppendEntriesArgs, reply *AppendEntriesReply) error {
	return t.call(addr, "Raft.AppendEntries", args, reply)
}

// SendInstallSnapshot sends an InstallSnapshot RPC to the peer at addr.
func (t *Transport) SendInstallSnapshot(addr string, args *InstallSnapshotArgs, reply *InstallSnapshotReply) error {
	return t.call(addr, "Raft.InstallSnapshot", args, reply)
}
