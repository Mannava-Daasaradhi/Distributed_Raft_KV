// Package client is a KV client with automatic leader discovery + retry.
// Fully provided (client-side glue, not Raft core): it talks to the nodes' HTTP
// API, follows leader redirects, and dedups writes with a per-client seq number.
package client

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"strconv"
	"time"
)

// Client round-robins across node HTTP endpoints, caching the last known leader.
type Client struct {
	addrs    []string // node HTTP addresses, e.g. "127.0.0.1:8001"
	leader   int      // index into addrs of the current leader guess
	clientID string
	seq      int64
	http     *http.Client
}

// New returns a client over the given node HTTP addresses.
func New(addrs []string) *Client {
	return &Client{
		addrs:    addrs,
		leader:   rand.Intn(len(addrs)),
		clientID: "cli-" + strconv.FormatInt(time.Now().UnixNano(), 36),
		http:     &http.Client{Timeout: 2 * time.Second},
	}
}

type writeReq struct {
	Key      string `json:"key"`
	Value    string `json:"value,omitempty"`
	ClientID string `json:"client_id"`
	SeqNum   int64  `json:"seq_num"`
}

type apiResp struct {
	Value    string `json:"value,omitempty"`
	Found    bool   `json:"found"`
	Err      string `json:"err,omitempty"`
	LeaderID int    `json:"leader_id,omitempty"`
}

// Set writes key=value, retrying across nodes until the leader commits it.
func (c *Client) Set(key, value string) error {
	c.seq++
	body, _ := json.Marshal(writeReq{Key: key, Value: value, ClientID: c.clientID, SeqNum: c.seq})
	_, err := c.doWrite("/set", body)
	return err
}

// Delete removes key.
func (c *Client) Delete(key string) error {
	c.seq++
	body, _ := json.Marshal(writeReq{Key: key, ClientID: c.clientID, SeqNum: c.seq})
	_, err := c.doWrite("/delete", body)
	return err
}

// Get reads key. found=false means the key is absent.
func (c *Client) Get(key string) (value string, found bool, err error) {
	var last error
	for attempt := 0; attempt < len(c.addrs)*3; attempt++ {
		addr := c.addrs[c.leader]
		resp, err := c.http.Get("http://" + addr + "/get?key=" + key)
		if err != nil {
			last = err
			c.rotate()
			continue
		}
		r, code := decode(resp)
		if code == http.StatusOK {
			return r.Value, r.Found, nil
		}
		c.followLeader(r)
		last = fmt.Errorf("node %s: %s", addr, r.Err)
		time.Sleep(50 * time.Millisecond)
	}
	return "", false, fmt.Errorf("get failed after retries: %w", last)
}

func (c *Client) doWrite(path string, body []byte) (apiResp, error) {
	var last error
	for attempt := 0; attempt < len(c.addrs)*4; attempt++ {
		addr := c.addrs[c.leader]
		resp, err := c.http.Post("http://"+addr+path, "application/json", bytes.NewReader(body))
		if err != nil {
			last = err
			c.rotate()
			time.Sleep(50 * time.Millisecond)
			continue
		}
		r, code := decode(resp)
		if code == http.StatusOK {
			return r, nil
		}
		c.followLeader(r)
		last = fmt.Errorf("node %s returned %d: %s", addr, code, r.Err)
		time.Sleep(50 * time.Millisecond)
	}
	return apiResp{}, fmt.Errorf("write failed after retries: %w", last)
}

// followLeader uses a redirect hint if present, else rotates to the next node.
func (c *Client) followLeader(r apiResp) {
	if r.LeaderID >= 0 && r.LeaderID < len(c.addrs) {
		c.leader = r.LeaderID
		return
	}
	c.rotate()
}

func (c *Client) rotate() { c.leader = (c.leader + 1) % len(c.addrs) }

func decode(resp *http.Response) (apiResp, int) {
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	var r apiResp
	_ = json.Unmarshal(b, &r)
	return r, resp.StatusCode
}
