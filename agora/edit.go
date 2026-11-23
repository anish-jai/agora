// Cross-owner edit requests. A requester sends an exact patch (replace Old with New) to the file's
// owner and resends it every tick until a reply. The owner keys each request by "From/Seq" and keeps
// the result, so a retried or duplicated request is answered again but applied at most once.

package agora

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// patchReq is a RequestEdit or RequestShared call waiting on the main loop.
type patchReq struct {
	path, old, new string
	shared         bool // only if the orchestrator owns the file
	reply          chan error
}

// pendingPatch is a remote edit we keep resending until a reply or its deadline.
type pendingPatch struct {
	patchReq
	deadline time.Time
}

// RequestEdit asks path's owner to replace the first old with new, blocking until done, declined or timeout.
// A decline wraps errDeclined with the owner's reason.
func (n *Node) RequestEdit(path, old, new string) error {
	return n.requestEdit(path, old, new, false)
}

// RequestShared is RequestEdit for the orchestrator's files, the ones it kept at the split or was handed back.
// It fails with errNotShared when a peer owns the file.
func (n *Node) RequestShared(path, old, new string) error {
	return n.requestEdit(path, old, new, true)
}

// requestEdit hands a patch to the main loop and waits for its result.
func (n *Node) requestEdit(path, old, new string, shared bool) error {
	reply := make(chan error, 1)
	select {
	case n.patchReq <- patchReq{path, old, new, shared, reply}:
	case <-n.done:
		return errClosed
	}
	select {
	case err := <-reply:
		return err
	case <-time.After(time.Duration(n.params.RequestMillis) * time.Millisecond):
		return errTimeout
	case <-n.done:
		return errClosed
	}
}

// declined turns an owner's result into what RequestEdit returns.
func declined(reason string) error {
	if reason == "" {
		return nil
	}
	return fmt.Errorf("%w: %s", errDeclined, reason)
}

// reason is the wire form of a result, empty for success.
func reason(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

// startPatch applies our own file's edit through the same dedup path as a remote one, or sends it to the owner.
func (n *Node) startPatch(req patchReq) {
	if req.shared && n.roster[req.path] != n.orch {
		req.reply <- errNotShared
		return
	}
	n.nextSeq++
	if n.guards[req.path] != nil {
		req.reply <- declined(reason(n.serveEdit(n.id, n.nextSeq, req.path, req.old, req.new)))
		return
	}
	if n.roster[req.path] == "" {
		req.reply <- errNoOwner
		return
	}
	p := &pendingPatch{req, time.Now().Add(time.Duration(n.params.RequestMillis) * time.Millisecond)}
	n.patches[n.nextSeq] = p
	n.sendPatch(n.nextSeq, p)
}

// sendPatch sends a pending edit to whoever our roster says owns the file now.
func (n *Node) sendPatch(seq int, p *pendingPatch) {
	n.send(n.roster[p.path], &Message{Type: MsgEdit, Seq: seq, Path: p.path, Old: p.old, New: p.new})
}

// retryPatches resends pending edits and forgets expired ones.
func (n *Node) retryPatches() {
	for seq, p := range n.patches {
		if time.Now().After(p.deadline) {
			// RequestEdit has already given up with errTimeout
			delete(n.patches, seq)
			continue
		}
		n.sendPatch(seq, p)
	}
}

// onEdit serves a peer's edit request and replies with its result.
func (n *Node) onEdit(msg *Message) {
	err := n.serveEdit(msg.From, msg.Seq, msg.Path, msg.Old, msg.New)
	n.send(msg.From, &Message{Type: MsgEditReply, Seq: msg.Seq, Path: msg.Path, OK: err == nil, Reason: reason(err)})
}

// onEditReply completes a pending edit; "not owner" means our roster was stale, so keep retrying.
func (n *Node) onEditReply(msg *Message) {
	p := n.patches[msg.Seq]
	if p == nil || msg.Reason == errNotOwner.Error() {
		return
	}
	delete(n.patches, msg.Seq)
	p.reply <- declined(msg.Reason)
}

// serveEdit applies request from/seq at most once, answering repeats with the first result.
func (n *Node) serveEdit(from string, seq int, path, old, new string) error {
	if n.guards[path] == nil || n.released[path] {
		// not recorded, so a retry that reaches the real owner still applies
		return errNotOwner
	}
	req := fmt.Sprintf("%s/%d", from, seq)
	if err, seen := n.applied[req]; seen {
		return err
	}
	err := n.applyEdit(path, old, new, req)
	n.applied[req] = err
	return err
}

// applyEdit patches a file we own inside an edit window, so reads see it before or after, never half done.
// The whole edit runs in one mainLoop step, so no app BeginEdit can interleave with it.
func (n *Node) applyEdit(path, old, new, req string) error {
	if _, open := n.edits[path]; open {
		return errEditing
	}
	if !n.leased() {
		return errLeaseExpired
	}
	full := filepath.Join(n.dir, filepath.FromSlash(path))
	cur, err := os.ReadFile(full)
	if err != nil {
		return err
	}
	if !strings.Contains(string(cur), old) || !n.policy.Review(path, cur, old, new) {
		return errRejected
	}
	n.doEdit(path, true)
	err = os.WriteFile(full, []byte(strings.Replace(string(cur), old, new, 1)), 0644)
	rec := n.edits[path]
	rec.Req = req
	n.edits[path] = rec
	n.doEdit(path, false)
	// applied cross-owner edits checkpoint like local ones
	n.shipCheckpoint()
	return err
}
