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
	errClosed     = errors.New("node closed")
	errNotOrch    = errors.New("not the orchestrator")
	errNotOwner   = errors.New("not the owner of this file")
	errNoOwner    = errors.New("file has no owner in the roster")
	errEditing    = errors.New("edit already in progress")
	errNotEditing = errors.New("no edit in progress")
	errTimeout    = errors.New("request timed out")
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
	wlog   *WriteLog

	inbox      chan *Message
	rosterReq  chan chan rosterSnap
	membersReq chan chan []string
	splitReq   chan chan error
	readReq    chan readReq
	editReq    chan editReq
	peek       chan func() // tests only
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
	guards    map[string]*guard    // one per file we own
	editStart map[string]time.Time // open edits, by path
	nextSeq   int
	pending   map[int]*pendingRead // our remote reads, by Seq
	cp        checkpoints
}

// NewNode starts a node serving the files under dir; the orchestrator starts as the only member.
// wlog may be nil, tests pass one shared log.
func NewNode(id string, t transport, dir string, isOrch bool, params *Params, policy *Policy, wlog *WriteLog) *Node {
	n := &Node{
		id:         id,
		t:          t,
		dir:        dir,
		isOrch:     isOrch,
		params:     params,
		policy:     policy,
		wlog:       wlog,
		inbox:      make(chan *Message),
		rosterReq:  make(chan chan rosterSnap),
		membersReq: make(chan chan []string),
		splitReq:   make(chan chan error),
		readReq:    make(chan readReq),
		editReq:    make(chan editReq),
		peek:       make(chan func()),
		quit:       make(chan struct{}),
		done:       make(chan struct{}),
		readDone:   make(chan struct{}),
		roster:     make(map[string]string),
		lastHeard:  make(map[string]time.Time),
		guards:     make(map[string]*guard),
		editStart:  make(map[string]time.Time),
		pending:    make(map[int]*pendingRead),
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

// Read returns path's current contents live from its owner, held while the owner is mid-edit.
func (n *Node) Read(path string) ([]byte, error) {
	reply := make(chan readResult, 1)
	select {
	case n.readReq <- readReq{path, reply}:
	case <-n.done:
		return nil, errClosed
	}
	select {
	case res := <-reply:
		return res.data, res.err
	case <-time.After(time.Duration(n.params.RequestMillis) * time.Millisecond):
		return nil, errTimeout
	case <-n.done:
		return nil, errClosed
	}
}

// BeginEdit holds reads of a file we own while the app rewrites it on disk.
func (n *Node) BeginEdit(path string) error {
	return n.edit(path, true)
}

// EndEdit releases held reads and logs the edit window.
func (n *Node) EndEdit(path string) error {
	return n.edit(path, false)
}

// edit hands a begin or end to the main loop.
func (n *Node) edit(path string, begin bool) error {
	reply := make(chan error, 1)
	select {
	case n.editReq <- editReq{path, begin, reply}:
	case <-n.done:
		return errClosed
	}
	return <-reply
}

// inLoop runs f on the main loop and waits, so tests can look at loop-owned state without racing.
func (n *Node) inLoop(f func()) {
	done := make(chan struct{})
	select {
	case n.peek <- func() { f(); close(done) }:
		<-done
	case <-n.done:
	}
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
	defer n.stopGuards()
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
				// reaping may hand us files
				n.syncGuards()
			} else if n.joined {
				n.send(n.orch, &Message{Type: MsgHeartbeat, Version: n.version})
				n.resendCheckpoint()
			}
			n.retryReads()
		case reply := <-n.rosterReq:
			reply <- rosterSnap{n.version, maps.Clone(n.roster)}
		case reply := <-n.membersReq:
			reply <- slices.Clone(n.members)
		case reply := <-n.splitReq:
			err := n.split()
			n.syncGuards()
			reply <- err
		case req := <-n.readReq:
			n.startRead(req)
		case req := <-n.editReq:
			err := n.doEdit(req.path, req.begin)
			// the guard is done writing, so the files on disk are whole
			if err == nil && !req.begin {
				n.shipCheckpoint()
			}
			req.reply <- err
		case f := <-n.peek:
			f()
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
	case MsgRead:
		n.onRead(msg)
	case MsgReadReply:
		n.onReadReply(msg)
	case MsgHeartbeatAck:
		// carries LeaseMs, not enforced yet
	case MsgCheckpointAck:
		n.onCheckpointAck(msg)
	case MsgJoin:
		if n.isOrch {
			n.onJoin(msg)
		}
	case MsgHeartbeat:
		if n.isOrch {
			n.onHeartbeat(msg)
		}
	case MsgCheckpoint:
		if n.isOrch {
			n.onCheckpoint(msg)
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
	n.syncGuards()
}
