// One Agora node per process over real UDP, the piece the agent API and the cross-laptop benchmark share.
// A room is the list of every node's "ip:port", the same list on every laptop.

package agorarun

import (
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agoraudp"
)

// Config is one node: where it listens, the room around it and the files it serves.
type Config struct {
	Addr   string   // this node's "ip:port", also its id, so it must be the address the others reach
	Room   []string // every node's address, ours included
	Dir    string   // the files it serves, "" for a fresh temp dir removed on Close
	Orch   bool     // start as the orchestrator, holding the files to split
	Params *agora.Params
	Policy *agora.Policy
}

// Running is a started node and the socket under it.
type Running struct {
	Node *agora.Node
	UDP  *agoraudp.Endpoint
	Dir  string
	temp bool
}

// Start listens on c.Addr and runs a node there, nil Params and Policy meaning the defaults.
func Start(c Config) (*Running, error) {
	params, policy := c.Params, c.Policy
	if params == nil {
		params = agora.NewParams()
	}
	if policy == nil {
		policy = agora.DefaultPolicy()
	}
	r := &Running{Dir: c.Dir}
	if r.Dir == "" {
		dir, err := os.MkdirTemp("", "agora-")
		if err != nil {
			return nil, err
		}
		r.Dir, r.temp = dir, true
	}
	e, err := agoraudp.Listen(c.Addr, c.Room)
	if err != nil {
		r.Close()
		return nil, err
	}
	r.UDP = e
	r.Node = agora.NewNode(c.Addr, e, r.Dir, c.Orch, params, policy, nil)
	return r, nil
}

// Close stops the node and its socket, and removes the dir if Start made it.
func (r *Running) Close() {
	if r.Node != nil {
		r.Node.Close()
	}
	if r.temp {
		os.RemoveAll(r.Dir)
	}
}

// ParseRoom expands "10.0.0.2:9000-9002,10.0.0.3:9000" into each address, sorted. Hosts are resolved
// to IPs, since a node's id must match the address its packets arrive from.
func ParseRoom(spec string) ([]string, error) {
	var room []string
	for _, part := range strings.Split(spec, ",") {
		host, ports, err := net.SplitHostPort(strings.TrimSpace(part))
		if err != nil {
			return nil, err
		}
		lo, hi, ok := strings.Cut(ports, "-")
		if !ok {
			hi = lo
		}
		first, err1 := strconv.Atoi(lo)
		last, err2 := strconv.Atoi(hi)
		if err := errors.Join(err1, err2); err != nil || first > last {
			return nil, fmt.Errorf("bad ports %q", ports)
		}
		for port := first; port <= last; port++ {
			addr, err := net.ResolveUDPAddr("udp4", net.JoinHostPort(host, strconv.Itoa(port)))
			if err != nil {
				return nil, err
			}
			room = append(room, addr.String())
		}
	}
	slices.Sort(room)
	return slices.Compact(room), nil
}

// OnHost returns the addresses in room on host, the nodes one laptop runs.
func OnHost(room []string, host string) []string {
	var mine []string
	for _, addr := range room {
		if h, _, _ := net.SplitHostPort(addr); h == host {
			mine = append(mine, addr)
		}
	}
	return mine
}

// ParamFlags adds -heartbeat, -dead, -reassign, -lease and -request in ms to fs, defaulting to
// agora.NewParams, and returns the Params that Parse fills in. Every node in a room needs the same ones.
func ParamFlags(fs *flag.FlagSet) *agora.Params {
	p := agora.NewParams()
	fs.IntVar(&p.HeartbeatMillis, "heartbeat", p.HeartbeatMillis, "ms between heartbeats")
	fs.IntVar(&p.DeadMillis, "dead", p.DeadMillis, "ms of silence before a peer is marked dead")
	fs.IntVar(&p.ReassignMillis, "reassign", p.ReassignMillis, "ms after dead before its files move")
	fs.IntVar(&p.LeaseMillis, "lease", p.LeaseMillis, "ms a lease lasts")
	fs.IntVar(&p.RequestMillis, "request", p.RequestMillis, "ms before a read or edit request gives up")
	return p
}

// SplitWhenJoined waits until orch sees size members, splits its files across them and returns the
// roster version the split made.
func SplitWhenJoined(orch *agora.Node, size int, timeout time.Duration) (int, error) {
	if !WaitUntil(timeout, func() bool { return len(orch.Members()) >= size }) {
		return 0, fmt.Errorf("only %d of %d nodes joined", len(orch.Members()), size)
	}
	if err := orch.Split(); err != nil {
		return 0, err
	}
	version, _ := orch.Roster()
	return version, nil
}

// WaitUntil polls cond every 10 ms until it holds or timeout passes, and reports whether it held.
func WaitUntil(timeout time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(10 * time.Millisecond)
	}
	return true
}
