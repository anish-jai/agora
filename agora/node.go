// A room member: one main loop owns all state, a read loop feeds it packets from the transport.

package agora

import (
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// Package-level errors for calls the node cannot serve.
var (
	errClosed       = errors.New("node closed")
	errNotOrch      = errors.New("not the orchestrator")
	errNotOwner     = errors.New("not the owner of this file")
	errNoOwner      = errors.New("file has no owner in the roster")
	errEditing      = errors.New("edit already in progress")
	errNotEditing   = errors.New("no edit in progress")
	errTimeout      = errors.New("request timed out")
	errLeaseExpired = errors.New("lease expired, cannot edit")
	errNotCached    = errors.New("no local copy, file was never read")
	errDeclined     = errors.New("edit declined")
	errRejected     = errors.New("old text missing or review said no")
	errNotShared    = errors.New("not one of the orchestrator's files")
	errNotMember    = errors.New("handover target is not in the room's cohort")
	errHandingOver  = errors.New("handover in progress")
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

// cachedReq is a ReadCached call waiting on the main loop.
type cachedReq struct {
	path  string
	reply chan cachedCopy
}

// cachedCopy is the last fetched contents of a file and the roster version it was fetched under.
type cachedCopy struct {
	data    []byte
	version int
	err     error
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

	inbox       chan *Message
	rosterReq   chan chan rosterSnap
	membersReq  chan chan []string
	splitReq    chan chan error
	readReq     chan readReq
	editReq     chan editReq
	cachedReq   chan cachedReq
	patchReq    chan patchReq
	releaseReq  chan releaseReq
	handoverReq chan handoverReq
	snapReq     chan chan Snapshot
	noticeReq   chan noticeReq
	inboxReq    chan chan []Notice
	peek        chan func() // tests only
	quit        chan struct{}
	done        chan struct{}
	readDone    chan struct{}

	// owned by mainLoop
	orch        string    // who we heartbeat to, learned from HELLO
	epoch       int       // orchestrator generation, bumped by every takeover
	orchHeard   time.Time // peers only, when the orchestrator last reached us
	joined      bool
	members     []string
	cohort      []string                // members at the first split, majorities are counted over it
	granted     int                     // highest epoch we granted a takeover claim for
	grantedTo   string                  // who got that grant, so a lost one can be sent again
	claim       *claim                  // our own running takeover claim
	nextClaim   time.Time               // no new claim of ours before this, gives the last one time to win
	prevOrch    string                  // orchestrator only: the one we replaced, until it is reaped
	rosterEpoch int                     // epoch our roster was published in
	boot        int                     // when we started or last started over, a JOIN carries it so a restart shows
	boots       map[string]int          // orchestrator only: member -> boot of its latest JOIN
	releases    map[int]*pendingRelease // our releases the orchestrator hasn't acked, by Seq
	released    map[string]bool         // files we gave up and may no longer edit
	handing     *handover               // orchestrator only: our planned handover in progress
	handedTo    string                  // who our orchestrator named as its successor
	handedEpoch int                     // and for which epoch
	unread      []Notice                // notices not yet taken with Inbox
	heard       map[string]bool         // notices we already filed, by "From/Seq"
	notices     map[int]*pendingNotice  // our notices the orchestrator hasn't acked, by Seq
	deliveries  map[string]*delivery    // orchestrator only: notices some members haven't acked, by "From/Seq"
	roster      map[string]string       // path -> owner
	version     int
	lastHeard   map[string]time.Time   // orchestrator only
	guards      map[string]*guard      // one per file we own
	edits       map[string]WriteRecord // open edits by path, End filled in at EndEdit
	nextSeq     int
	hbSent      map[int]time.Time    // heartbeat Seq -> send time, until acked or too old to matter
	leaseUntil  time.Time            // peers only, the orchestrator grants leases and is never fenced
	pending     map[int]*pendingRead // our remote reads, by Seq
	cp          checkpoints
	cache       map[string]cachedCopy // last successful remote Read of each path
	patches     map[int]*pendingPatch // our RequestEdits, by Seq
	applied     map[string]error      // dedup: request id -> result, for files we own
}

// NewNode starts a node serving the files under dir; the orchestrator starts as the only member.
// wlog may be nil, tests pass one shared log.
func NewNode(id string, t transport, dir string, isOrch bool, params *Params, policy *Policy, wlog *WriteLog) *Node {
	n := &Node{
		id:          id,
		t:           t,
		dir:         dir,
		isOrch:      isOrch,
		params:      params,
		policy:      policy,
		wlog:        wlog,
		inbox:       make(chan *Message),
		rosterReq:   make(chan chan rosterSnap),
		membersReq:  make(chan chan []string),
		splitReq:    make(chan chan error),
		readReq:     make(chan readReq),
		editReq:     make(chan editReq),
		cachedReq:   make(chan cachedReq),
		patchReq:    make(chan patchReq),
		releaseReq:  make(chan releaseReq),
		handoverReq: make(chan handoverReq),
		snapReq:     make(chan chan Snapshot),
		noticeReq:   make(chan noticeReq),
		inboxReq:    make(chan chan []Notice),
		heard:       make(map[string]bool),
		notices:     make(map[int]*pendingNotice),
		deliveries:  make(map[string]*delivery),
		releases:    make(map[int]*pendingRelease),
		released:    make(map[string]bool),
		peek:        make(chan func()),
		quit:        make(chan struct{}),
		done:        make(chan struct{}),
		readDone:    make(chan struct{}),
		roster:      make(map[string]string),
		lastHeard:   make(map[string]time.Time),
		guards:      make(map[string]*guard),
		edits:       make(map[string]WriteRecord),
		hbSent:      make(map[int]time.Time),
		pending:     make(map[int]*pendingRead),
		cache:       make(map[string]cachedCopy),
		patches:     make(map[int]*pendingPatch),
		applied:     make(map[string]error),
		boot:        int(time.Now().UnixNano()),
		boots:       make(map[string]int),
		cp: checkpoints{
			// starting at the boot time keeps a restarted node's checkpoints newer than its old ones
			nextSeq:  int(time.Now().UnixNano()),
			shadow:   make(map[string][]byte),
			acked:    make(map[string]int),
			mirrored: make(map[string]int),
		},
	}
	if isOrch {
		n.orch, n.joined, n.members = id, true, []string{id}
	}
	// request ids are "id/Seq", starting at the boot time keeps a restarted node's apart from its old ones
	n.nextSeq = n.boot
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

// ReadCached returns our local copy of path without asking the owner, like an AFS cache it may be stale.
// The int is the roster version the copy was fetched under; our own files are always current.
func (n *Node) ReadCached(path string) ([]byte, int, error) {
	reply := make(chan cachedCopy, 1)
	select {
	case n.cachedReq <- cachedReq{path, reply}:
	case <-n.done:
		return nil, 0, errClosed
	}
	c := <-reply
	return c.data, c.version, c.err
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
				n.heartbeat()
				n.resendCheckpoint()
				n.watchOrch()
			}
			n.retryReads()
			n.retryPatches()
			n.retryReleases()
			n.retryNotices()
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
		case req := <-n.cachedReq:
			n.readCached(req)
		case req := <-n.patchReq:
			n.startPatch(req)
		case req := <-n.releaseReq:
			n.startRelease(req)
		case req := <-n.handoverReq:
			n.startHandover(req)
		case reply := <-n.snapReq:
			reply <- n.snapshot()
		case req := <-n.noticeReq:
			n.startNotice(req)
		case reply := <-n.inboxReq:
			reply <- n.unread
			n.unread = nil
		case f := <-n.peek:
			f()
		}
	}
}

// heartbeat pings the orchestrator, remembering when so the lease can count from the send.
func (n *Node) heartbeat() {
	if n.orch == "" {
		return
	}
	now := time.Now()
	for seq, sent := range n.hbSent {
		// an ack for this one would grant a lease already over
		if now.Sub(sent) > time.Duration(n.params.LeaseMillis)*time.Millisecond {
			delete(n.hbSent, seq)
		}
	}
	version := n.version
	if n.rosterEpoch < n.epoch {
		// our roster predates this orchestrator, a version below all of its makes it send the current one
		version = -1
	}
	n.nextSeq++
	n.hbSent[n.nextSeq] = now
	n.send(n.orch, &Message{Type: MsgHeartbeat, Seq: n.nextSeq, Version: version})
}

// onHeartbeatAck extends the lease to the acked heartbeat's send time plus LeaseMs.
// Counting from the send keeps our lease ending before the orchestrator's view of it.
func (n *Node) onHeartbeatAck(msg *Message) {
	sent, ok := n.hbSent[msg.Seq]
	if !ok {
		return
	}
	for seq := range n.hbSent {
		if seq <= msg.Seq {
			delete(n.hbSent, seq)
		}
	}
	// a reordered ack for an older heartbeat must not shorten the lease
	if until := sent.Add(time.Duration(msg.LeaseMs) * time.Millisecond); until.After(n.leaseUntil) {
		n.leaseUntil = until
	}
}

// leased reports whether we may start an edit now: a peer needs a live lease, the orchestrator its majority.
// An orchestrator handing over has stopped writing so its successor can take its files at once.
func (n *Node) leased() bool {
	if n.isOrch {
		return n.quorate() && n.handing == nil
	}
	return time.Now().Before(n.leaseUntil)
}

// fromOrch reports whether only an orchestrator sends this type of message.
func fromOrch(t MsgType) bool {
	switch t {
	case MsgHello, MsgWelcome, MsgRoster, MsgHeartbeatAck, MsgCheckpointAck, MsgMirror, MsgReleaseAck, MsgHandover:
		return true
	}
	return false
}

// heardOrch vets an orchestrator's message: a stale epoch is dropped and a newer one adopted.
func (n *Node) heardOrch(msg *Message) bool {
	if msg.Epoch < n.epoch {
		return false
	}
	if msg.Epoch > n.epoch {
		if h := n.handing; h != nil && msg.From == h.target {
			n.endHandover(nil)
		}
		if n.isOrch {
			n.demote()
		}
		n.adopt(msg.From, msg.Epoch)
	}
	if msg.From == n.orch {
		n.orchHeard = time.Now()
	}
	return true
}

// adopt switches to a newer orchestrator, which needs our files afresh and whose acks start over.
func (n *Node) adopt(orch string, epoch int) {
	n.orch, n.epoch, n.claim = orch, epoch, nil
	clear(n.hbSent)
	if n.joined {
		n.shipCheckpoint()
		// what we mirrored as standby may be the only copy of a dead owner's files
		n.cp.upload = maps.Clone(n.cp.acked)
		delete(n.cp.upload, n.id)
	}
}

// reset forgets the room and starts over as a fresh peer, which joins again on the next HELLO.
func (n *Node) reset() {
	n.boot = int(time.Now().UnixNano())
	n.joined, n.version, n.rosterEpoch = false, 0, 0
	n.roster, n.members, n.cohort = make(map[string]string), nil, nil
	n.leaseUntil, n.claim, n.cp.unacked = time.Time{}, nil, nil
	clear(n.hbSent)
	n.syncGuards()
}

// handle dispatches one incoming message by type.
func (n *Node) handle(msg *Message) {
	if fromOrch(msg.Type) && !n.heardOrch(msg) {
		return
	}
	switch msg.Type {
	case MsgHello:
		// keep answering HELLOs until a WELCOME arrives, that is the JOIN retry
		if !n.isOrch && !n.joined {
			n.orch = msg.From
			n.send(msg.From, &Message{Type: MsgJoin, Seq: n.boot})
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
	case MsgEdit:
		n.onEdit(msg)
	case MsgEditReply:
		n.onEditReply(msg)
	case MsgHeartbeatAck:
		if msg.From == n.orch {
			n.onHeartbeatAck(msg)
		}
	case MsgCheckpointAck:
		n.onCheckpointAck(msg)
	case MsgJoin:
		if n.isOrch && n.handing == nil {
			n.onJoin(msg)
		}
	case MsgHeartbeat:
		if n.isOrch {
			n.onHeartbeat(msg)
		}
	case MsgCheckpoint:
		if n.isOrch && n.handing == nil {
			n.onCheckpoint(msg)
		}
	case MsgMirror:
		n.onMirror(msg)
	case MsgMirrorAck:
		if n.isOrch {
			n.onMirrorAck(msg)
		}
	case MsgRelease:
		if n.isOrch && n.handing == nil {
			n.onRelease(msg)
		}
	case MsgReleaseAck:
		n.onReleaseAck(msg)
	case MsgHandover:
		n.onHandover(msg)
	case MsgNotice, MsgEscalate:
		if n.isOrch {
			n.onNotice(msg)
		} else if msg.From == n.orch {
			n.onDelivery(msg)
		}
	case MsgNoticeAck:
		if n.isOrch {
			n.onDelivered(msg)
		} else if msg.From == n.orch {
			n.onNoticeAck(msg)
		}
	case MsgTakeover:
		n.onTakeover(msg)
	case MsgGrant:
		n.onGrant(msg)
	}
}

// readCached answers a ReadCached from our guard if we own the file, otherwise from the cache.
func (n *Node) readCached(req cachedReq) {
	if g := n.guards[req.path]; g != nil {
		version := n.version
		g.reads <- func(data []byte, err error) { req.reply <- cachedCopy{data, version, err} }
		return
	}
	c, ok := n.cache[req.path]
	if !ok {
		c.err = errNotCached
	}
	req.reply <- c
}

// send fires a message at one node.
func (n *Node) send(to string, msg *Message) {
	n.t.Send(to, n.wire(msg))
}

// wire stamps a message with our id and epoch and marshals it, every outgoing packet goes through here.
func (n *Node) wire(msg *Message) []byte {
	msg.From, msg.Epoch = n.id, n.epoch
	return marshal(msg)
}

// installRoster adopts a newer roster and writes out the files it newly hands to us.
// A newer orchestrator's roster always wins, whatever version the old one reached.
func (n *Node) installRoster(msg *Message) {
	if msg.Epoch < n.rosterEpoch || msg.Epoch == n.rosterEpoch && msg.Version <= n.version {
		return
	}
	if !slices.Contains(msg.Members, n.id) {
		// the room dropped us while we were away
		n.reset()
		return
	}
	gained := false
	for path, owner := range msg.Roster {
		gained = gained || owner == n.id && n.roster[path] != n.id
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
	n.version, n.rosterEpoch, n.roster, n.members = msg.Version, msg.Epoch, msg.Roster, msg.Members
	if msg.Cohort != nil {
		n.cohort = msg.Cohort
	}
	n.syncGuards()
	if gained {
		// confirms what we were handed, so the orchestrator and standby hold it under our name
		n.shipCheckpoint()
	}
}
