// Per-file guards and the read path. Each file we own has one guard goroutine, the only code that reads
// it from disk for others. Between BeginEdit and EndEdit the guard queues reads and serves them after,
// so a reader sees the whole file before or after an edit, never the half-written one in between.

package agora

import (
	"errors"
	"os"
	"path/filepath"
	"time"
)

// readReq is a Read call waiting on the main loop.
type readReq struct {
	path  string
	reply chan readResult
}

// readResult is what a Read returns.
type readResult struct {
	data []byte
	err  error
}

// editReq is a BeginEdit or EndEdit call waiting on the main loop.
type editReq struct {
	path  string
	begin bool
	reply chan error
}

// pendingRead is a remote read we keep resending until a reply or its deadline.
type pendingRead struct {
	path     string
	reply    chan readResult
	deadline time.Time
}

// guard owns disk reads of one file.
type guard struct {
	full  string
	reads chan func([]byte, error)
	begin chan struct{}
	end   chan struct{}
	quit  chan struct{}
}

// startGuard starts the goroutine guarding the file at full.
func startGuard(full string) *guard {
	g := &guard{
		full:  full,
		reads: make(chan func([]byte, error)),
		begin: make(chan struct{}),
		end:   make(chan struct{}),
		quit:  make(chan struct{}),
	}
	go g.run()
	return g
}

// run serves reads one at a time, queueing them while an edit is open.
func (g *guard) run() {
	editing := false
	var held []func([]byte, error)
	serve := func(done func([]byte, error)) {
		data, err := os.ReadFile(g.full)
		done(data, err)
	}
	for {
		select {
		case done := <-g.reads:
			if editing {
				held = append(held, done)
			} else {
				serve(done)
			}
		case <-g.begin:
			editing = true
		case <-g.end:
			editing = false
			for _, done := range held {
				serve(done)
			}
			held = nil
		case <-g.quit:
			return
		}
	}
}

// syncGuards starts guards for files we now own and stops them for files we lost.
func (n *Node) syncGuards() {
	for path, owner := range n.roster {
		if owner == n.id && n.guards[path] == nil {
			n.guards[path] = startGuard(filepath.Join(n.dir, filepath.FromSlash(path)))
		}
	}
	for path, g := range n.guards {
		if n.roster[path] != n.id {
			close(g.quit)
			delete(n.guards, path)
			delete(n.edits, path)
			delete(n.released, path)
		}
	}
}

// stopGuards stops every guard when the node closes.
func (n *Node) stopGuards() {
	for _, g := range n.guards {
		close(g.quit)
	}
}

// doEdit opens or closes an edit window on a file we own, logging it on close.
func (n *Node) doEdit(path string, begin bool) error {
	g := n.guards[path]
	if g == nil || n.released[path] {
		return errNotOwner
	}
	rec, open := n.edits[path]
	if begin {
		if open {
			return errEditing
		}
		if !n.leased() {
			return errLeaseExpired
		}
		// the guard has taken this before BeginEdit returns, so no read is mid-file
		g.begin <- struct{}{}
		// zero LeaseUntil on the orchestrator, its majority is its lease
		n.edits[path] = WriteRecord{Node: n.id, Path: path, Start: time.Now(), LeaseUntil: n.leaseUntil}
		return nil
	}
	if !open {
		return errNotEditing
	}
	rec.Version, rec.End = n.version, time.Now()
	n.wlog.Add(rec)
	delete(n.edits, path)
	g.end <- struct{}{}
	return nil
}

// startRead serves a Read from our own guard, or sends it to the owner and remembers it by Seq.
func (n *Node) startRead(req readReq) {
	if g := n.guards[req.path]; g != nil {
		g.reads <- func(data []byte, err error) { req.reply <- readResult{data, err} }
		return
	}
	if n.roster[req.path] == "" {
		req.reply <- readResult{nil, errNoOwner}
		return
	}
	n.nextSeq++
	n.pending[n.nextSeq] = &pendingRead{
		path:     req.path,
		reply:    req.reply,
		deadline: time.Now().Add(time.Duration(n.params.RequestMillis) * time.Millisecond),
	}
	n.send(n.roster[req.path], &Message{Type: MsgRead, Seq: n.nextSeq, Path: req.path})
}

// retryReads resends pending remote reads to the current owner and forgets expired ones.
func (n *Node) retryReads() {
	for seq, p := range n.pending {
		if time.Now().After(p.deadline) {
			// Read has already given up with errTimeout
			delete(n.pending, seq)
			continue
		}
		n.send(n.roster[p.path], &Message{Type: MsgRead, Seq: seq, Path: p.path})
	}
}

// onRead answers a peer's read through the file's guard.
func (n *Node) onRead(msg *Message) {
	from, seq, path := msg.From, msg.Seq, msg.Path
	g := n.guards[path]
	if g == nil {
		n.send(from, &Message{Type: MsgReadReply, Seq: seq, Path: path, Reason: errNotOwner.Error()})
		return
	}
	// the guard replies on its own goroutine, possibly after an edit ends
	g.reads <- func(data []byte, err error) {
		reply := &Message{Type: MsgReadReply, Seq: seq, Path: path, Data: data, OK: err == nil}
		if err != nil {
			reply.Reason = err.Error()
		}
		n.send(from, reply)
	}
}

// onReadReply completes a pending read, a duplicate or late reply finds nothing and is dropped.
func (n *Node) onReadReply(msg *Message) {
	p := n.pending[msg.Seq]
	if p == nil {
		return
	}
	delete(n.pending, msg.Seq)
	if !msg.OK {
		p.reply <- readResult{nil, errors.New(msg.Reason)}
		return
	}
	n.cache[p.path] = cachedCopy{data: msg.Data, version: n.version}
	p.reply <- readResult{msg.Data, nil}
}
