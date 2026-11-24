// Handing files back. An owner that is done with a file releases it to the orchestrator, which takes it
// over with its final contents and from then on applies everyone's patches to it through RequestShared.

package agora

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// releaseReq is a Release or Done call waiting on the main loop.
type releaseReq struct {
	path  string // "" for every file we own
	reply chan error
}

// pendingRelease is a release we keep resending until the orchestrator acks it.
type pendingRelease struct {
	msg   *Message
	reply chan error
}

// Release hands a file we own back to the orchestrator, blocking until it holds the file or the timeout.
// After errTimeout the release is still under way and the file stays closed to our edits.
func (n *Node) Release(path string) error {
	return n.release(path)
}

// Done releases every file we own.
func (n *Node) Done() error {
	return n.release("")
}

// release hands a release to the main loop and waits for the orchestrator's ack.
func (n *Node) release(path string) error {
	reply := make(chan error, 1)
	select {
	case n.releaseReq <- releaseReq{path, reply}:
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

// startRelease closes the files to our own edits and sends their final contents to the orchestrator.
func (n *Node) startRelease(req releaseReq) {
	paths := []string{req.path}
	if req.path == "" {
		paths = nil
		for path := range n.guards {
			paths = append(paths, path)
		}
	}
	files := make(map[string][]byte)
	for _, path := range paths {
		if n.guards[path] == nil || n.released[path] {
			req.reply <- errNotOwner
			return
		}
		if _, open := n.edits[path]; open {
			req.reply <- errEditing
			return
		}
		data, err := os.ReadFile(filepath.Join(n.dir, filepath.FromSlash(path)))
		if err != nil {
			req.reply <- err
			return
		}
		files[path] = data
	}
	if n.isOrch || len(files) == 0 {
		// the orchestrator's files are already where a release would put them
		req.reply <- nil
		return
	}
	for path := range files {
		n.released[path] = true
	}
	n.nextSeq++
	p := &pendingRelease{&Message{Type: MsgRelease, Seq: n.nextSeq, Files: files}, req.reply}
	n.releases[n.nextSeq] = p
	n.send(n.orch, p.msg)
}

// retryReleases resends unacked releases to the current orchestrator, with no deadline: once a file is
// closed to our edits, only the orchestrator taking it can settle who owns it.
func (n *Node) retryReleases() {
	for _, p := range n.releases {
		n.send(n.orch, p.msg)
	}
}

// onReleaseAck completes a release, a duplicate ack finds nothing and is dropped.
func (n *Node) onReleaseAck(msg *Message) {
	if p := n.releases[msg.Seq]; p != nil {
		delete(n.releases, msg.Seq)
		p.reply <- nil
	}
}

// onRelease takes over the files a member hands back. A resent release finds the files already ours,
// so it is applied once; the ack waits until the standby has its copy, like a checkpoint's.
func (n *Node) onRelease(msg *Message) {
	taken := false
	for path, data := range msg.Files {
		owner, known := n.roster[path]
		if owner == msg.From && filepath.IsLocal(path) {
			n.cp.shadow[path] = data
			n.restore(path)
			n.roster[path] = n.id
			taken = true
		} else if known && owner == n.prevOrch {
			// released to the orchestrator we replaced, whose files come to us: keep the final contents
			n.cp.shadow[path] = data
		}
	}
	if taken {
		n.publish()
		n.syncGuards()
		n.shipCheckpoint()
		n.notify(fmt.Sprintf("%s released %s", msg.From, strings.Join(slices.Sorted(maps.Keys(msg.Files)), ", ")))
	}
	if sb := n.standby(); sb == "" || n.cp.mirrored[n.id] >= n.cp.acked[n.id] {
		n.send(msg.From, &Message{Type: MsgReleaseAck, Seq: msg.Seq})
	}
}
