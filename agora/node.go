// A room member: one main loop owns all state, a read loop feeds it packets from the transport.

package agora

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/cmu440/agoranet"
)

// Package-level errors for calls the node cannot serve.
var (
	errClosed  = errors.New("node closed")
	errNotOrch = errors.New("not the orchestrator")
)

// transport is the slice of a network endpoint the node uses, *agoranet.Endpoint satisfies it.
type transport interface {
	Send(to string, data []byte)
	Broadcast(data []byte)
	Recv() <-chan agoranet.Packet
	Close()
}

// rosterSnap is a copy of the roster handed out to API callers.
type rosterSnap struct {
	version int
	roster  map[string]string
}

// Node is one laptop in the room, either a peer or the orchestrator.
type Node struct {
	id     string
	t      transport
	dir    string
	isOrch bool
	params *Params
	policy *Policy

	inbox      chan *Message
	rosterReq  chan chan rosterSnap
	membersReq chan chan []string
	splitReq   chan chan error
	quit       chan struct{}
	done       chan struct{}
	readDone   chan struct{}

	// owned by mainLoop
	orch      string // who we heartbeat to, learned from HELLO
	joined    bool
	members   []string
	roster    map[string]string // path -> owner
	version   int
	lastHeard map[string]time.Time // orchestrator only
}

// NewNode starts a node serving the files under dir; the orchestrator starts as the only member.
func NewNode(id string, t transport, dir string, isOrch bool, params *Params, policy *Policy) *Node {
	n := &Node{
		id:         id,
		t:          t,
		dir:        dir,
		isOrch:     isOrch,
		params:     params,
		policy:     policy,
		inbox:      make(chan *Message),
		rosterReq:  make(chan chan rosterSnap),
		membersReq: make(chan chan []string),
		splitReq:   make(chan chan error),
		quit:       make(chan struct{}),
		done:       make(chan struct{}),
		readDone:   make(chan struct{}),
		roster:     make(map[string]string),
		lastHeard:  make(map[string]time.Time),
	}
	if isOrch {
		n.orch, n.joined, n.members = id, true, []string{id}
	}
	go n.mainLoop()
	go n.readLoop()
	return n
}

// Roster returns the roster version and a copy of the path -> owner map.
func (n *Node) Roster() (int, map[string]string) {
	reply := make(chan rosterSnap, 1)
	select {
	case n.rosterReq <- reply:
	case <-n.done:
		return 0, nil
	}
	s := <-reply
	return s.version, s.roster
}

// Owner returns the owner of path, or "" if the roster doesn't list it.
func (n *Node) Owner(path string) string {
	_, roster := n.Roster()
	return roster[path]
}

// Members returns the room members as this node last heard them.
func (n *Node) Members() []string {
	reply := make(chan []string, 1)
	select {
	case n.membersReq <- reply:
	case <-n.done:
		return nil
	}
	return <-reply
}

// Split hands every file under the orchestrator's dir out to the current members.
func (n *Node) Split() error {
	if !n.isOrch {
		return errNotOrch
	}
	reply := make(chan error, 1)
	select {
	case n.splitReq <- reply:
	case <-n.done:
		return errClosed
	}
	return <-reply
}

// Close stops both loops and the transport, and waits for them to exit.
func (n *Node) Close() {
	close(n.quit)
	n.t.Close()
	<-n.readDone
	<-n.done
}

// readLoop decodes packets and hands them to the main loop until the transport closes.
func (n *Node) readLoop() {
	defer close(n.readDone)
	for p := range n.t.Recv() {
		msg, err := unmarshal(p.Data)
		if err != nil {
			continue
		}
		// trust the network over the payload
		msg.From = p.From
		select {
		case n.inbox <- msg:
		case <-n.quit:
			return
		}
	}
}

// mainLoop owns all node state and serves packets, ticks and API calls one at a time.
func (n *Node) mainLoop() {
	defer close(n.done)
	tick := time.NewTicker(time.Duration(n.params.HeartbeatMillis) * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-n.quit:
			return
		case msg := <-n.inbox:
			n.handle(msg)
		case <-tick.C:
			if n.isOrch {
				n.orchTick()
			} else if n.joined {
				n.send(n.orch, &Message{Type: MsgHeartbeat, Version: n.version})
			}
		case reply := <-n.rosterReq:
			reply <- rosterSnap{n.version, maps.Clone(n.roster)}
		case reply := <-n.membersReq:
			reply <- slices.Clone(n.members)
		case reply := <-n.splitReq:
			reply <- n.split()
		}
	}
}

// handle dispatches one incoming message by type.
func (n *Node) handle(msg *Message) {
	switch msg.Type {
	case MsgHello:
		// keep answering HELLOs until a WELCOME arrives, that is the JOIN retry
		if !n.isOrch && !n.joined {
			n.orch = msg.From
			n.send(msg.From, &Message{Type: MsgJoin})
		}
	case MsgWelcome:
		if !n.joined && msg.From == n.orch {
			n.joined = true
			n.members = msg.Members
			n.installRoster(msg)
		}
	case MsgRoster:
		if msg.From == n.orch {
			n.installRoster(msg)
		}
	case MsgHeartbeatAck:
		// carries LeaseMs, not enforced yet
	case MsgJoin:
		if n.isOrch {
			n.onJoin(msg)
		}
	case MsgHeartbeat:
		if n.isOrch {
			n.onHeartbeat(msg)
		}
	}
}

// send fires a message at one node.
func (n *Node) send(to string, msg *Message) {
	n.t.Send(to, n.wire(msg))
}

// wire stamps a message with our id and epoch and marshals it, every outgoing packet goes through here.
func (n *Node) wire(msg *Message) []byte {
	msg.From, msg.Epoch = n.id, 0
	return marshal(msg)
}

// installRoster adopts a newer roster and writes out the files it newly hands to us.
func (n *Node) installRoster(msg *Message) {
	if msg.Version <= n.version {
		return
	}
	for path, data := range msg.Files {
		// files we already owned may have local edits, never overwrite them
		if msg.Roster[path] != n.id || n.roster[path] == n.id || !filepath.IsLocal(path) {
			continue
		}
		full := filepath.Join(n.dir, filepath.FromSlash(path))
		os.MkdirAll(filepath.Dir(full), 0755)
		os.WriteFile(full, data, 0644)
	}
	n.version, n.roster, n.members = msg.Version, msg.Roster, msg.Members
}
