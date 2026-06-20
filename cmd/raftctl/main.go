// Command raftctl is a thin CLI over the cluster: status / set / get / delete.
//
//	raftctl status
//	raftctl set <key> <value>
//	raftctl get <key>
//	raftctl delete <key>
//
// Node HTTP addresses default to 127.0.0.1:8001..8005; override with -nodes
// (comma-separated, in node-id order) or the RAFTKV_NODES env var.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Mannava-Daasaradhi/Distributed_Raft_KV/client"
)

func defaultNodes() []string {
	if env := os.Getenv("RAFTKV_NODES"); env != "" {
		return strings.Split(env, ",")
	}
	return []string{
		"127.0.0.1:8001", "127.0.0.1:8002", "127.0.0.1:8003",
		"127.0.0.1:8004", "127.0.0.1:8005",
	}
}

func main() {
	nodesFlag := flag.String("nodes", "", "comma-separated node HTTP addrs in id order")
	flag.Parse()

	nodes := defaultNodes()
	if *nodesFlag != "" {
		nodes = strings.Split(*nodesFlag, ",")
	}
	args := flag.Args()
	if len(args) == 0 {
		usage()
		os.Exit(2)
	}

	switch args[0] {
	case "status":
		cmdStatus(nodes)
	case "set":
		requireArgs(args, 3, "set <key> <value>")
		c := client.New(nodes)
		if err := c.Set(args[1], args[2]); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	case "get":
		requireArgs(args, 2, "get <key>")
		c := client.New(nodes)
		v, found, err := c.Get(args[1])
		if err != nil {
			fail(err)
		}
		if !found {
			fmt.Println("NOT_FOUND")
			return
		}
		fmt.Println(v)
	case "delete":
		requireArgs(args, 2, "delete <key>")
		c := client.New(nodes)
		if err := c.Delete(args[1]); err != nil {
			fail(err)
		}
		fmt.Println("OK")
	default:
		usage()
		os.Exit(2)
	}
}

type status struct {
	ID          int    `json:"ID"`
	Role        string `json:"Role"`
	Term        int    `json:"Term"`
	LeaderID    int    `json:"LeaderID"`
	LogEntries  int    `json:"LogEntries"`
	CommitIndex int    `json:"CommitIndex"`
}

func cmdStatus(nodes []string) {
	hc := &http.Client{Timeout: 1 * time.Second}
	leaders := 0
	for i, addr := range nodes {
		resp, err := hc.Get("http://" + addr + "/status")
		if err != nil {
			fmt.Printf("Node %d (%s): UNREACHABLE (%v)\n", i, addr, err)
			continue
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		var s status
		if err := json.Unmarshal(b, &s); err != nil {
			fmt.Printf("Node %d (%s): bad status\n", i, addr)
			continue
		}
		if s.Role == "LEADER" {
			leaders++
		}
		fmt.Printf("Node %d: %-9s | Term: %d | Log: %d entries | Commit: %d\n",
			s.ID, s.Role, s.Term, s.LogEntries, s.CommitIndex)
	}
	fmt.Printf("\nLeaders: %d (Definition of Done #1 wants exactly 1)\n", leaders)
}

func requireArgs(args []string, n int, form string) {
	if len(args) < n {
		fail(fmt.Errorf("usage: raftctl %s", form))
	}
}

func usage() {
	fmt.Fprintln(os.Stderr, "usage: raftctl [status|set <k> <v>|get <k>|delete <k>] [-nodes a,b,c]")
}

func fail(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
