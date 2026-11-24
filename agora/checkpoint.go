// Checkpoints: owners ship whole files to the orchestrator after each edit, so a new owner can
// restart from the last acked state (backward recovery). The orchestrator keeps them as shadow copies
// and mirrors each one to the standby before acking, so an acked checkpoint lives on two laptops.

package agora

import (
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// checkpoints is the peer's outgoing checkpoint, the orchestrator's shadow copies and log, and the standby's mirror of them.
type checkpoints struct {
	nextSeq int
	unacked *Message // latest checkpoint not acked yet, resent every tick

	shadow map[string][]byte // path -> last acked contents
	acked  map[string]int    // owner -> highest checkpoint seq taken
	log    []logEntry

	standby  string         // orchestrator only: whose acks mirrored counts
	mirrored map[string]int // orchestrator only: owner -> highest seq the standby confirmed
	upload   map[string]int // owner -> seq of a mirrored checkpoint the new orchestrator hasn't taken from us yet
}

// logEntry is one accepted checkpoint in the orchestrator's append-only log.
type logEntry struct {
	Owner string
	Seq   int
	Paths []string
	At    time.Time
}

// standby returns the member that mirrors the orchestrator: the lowest id that isn't the orchestrator, "" if none.
// The orchestrator we replaced is skipped, it is most likely dead. During a handover the target mirrors,
// so it holds everything by the time it takes over.
func (n *Node) standby() string {
	if n.handing != nil {
		return n.handing.target
	}
	var sb string
	for _, m := range n.members {
		if m != n.orch && m != n.prevOrch && (sb == "" || m < sb) {
			sb = m
		}
	}
	return sb
}

// shipCheckpoint sends every file we own to the orchestrator, replacing any older unacked checkpoint.
// The orchestrator has no one above it, so its own files go straight into its shadow copies for the standby.
func (n *Node) shipCheckpoint() {
	files := make(map[string][]byte)
	for path, owner := range n.roster {
		if owner != n.id {
			continue
		}
		if data, err := os.ReadFile(filepath.Join(n.dir, filepath.FromSlash(path))); err == nil {
			files[path] = data
		}
	}
	n.cp.nextSeq++
	if n.isOrch {
		maps.Copy(n.cp.shadow, files)
		n.cp.acked[n.id] = n.cp.nextSeq
		n.mirrorPending()
		return
	}
	n.cp.unacked = &Message{Type: MsgCheckpoint, Seq: n.cp.nextSeq, Files: files}
	n.send(n.orch, n.cp.unacked)
}

// resendCheckpoint retries the unacked checkpoint, the first one or its ack may have been lost.
// After a takeover it also offers the new orchestrator what we mirrored for the old one.
func (n *Node) resendCheckpoint() {
	if n.cp.unacked != nil {
		n.send(n.orch, n.cp.unacked)
	}
	for owner, seq := range n.cp.upload {
		n.send(n.orch, &Message{Type: MsgCheckpoint, Owner: owner, Seq: seq, Files: n.shadowOf(owner)})
	}
}

// shadowOf collects the shadow copies of the files owner holds in the roster.
func (n *Node) shadowOf(owner string) map[string][]byte {
	files := make(map[string][]byte)
	for path, o := range n.roster {
		if data, ok := n.cp.shadow[path]; ok && o == owner {
			files[path] = data
		}
	}
	return files
}

// onCheckpointAck clears the pending checkpoint or upload, acks for older ones are ignored.
func (n *Node) onCheckpointAck(msg *Message) {
	if msg.Owner != "" {
		if n.cp.upload[msg.Owner] == msg.Seq {
			delete(n.cp.upload, msg.Owner)
		}
		return
	}
	if n.cp.unacked != nil && msg.Seq == n.cp.unacked.Seq {
		n.cp.unacked = nil
	}
}

// onCheckpoint stores a member's files as shadow copies, skipping duplicates and stale ones.
// A former standby may send one on behalf of another owner, possibly a dead one whose only copy it held.
// The ack waits until the checkpoint has its second copy.
func (n *Node) onCheckpoint(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		return
	}
	owner := msg.From
	if msg.Owner != "" {
		owner = msg.Owner
	}
	if msg.Seq > n.cp.acked[owner] {
		var paths []string
		for path, data := range msg.Files {
			// only the current owner's files may overwrite a shadow copy
			if n.roster[path] == owner {
				n.cp.shadow[path] = data
				paths = append(paths, path)
			}
		}
		slices.Sort(paths)
		n.cp.acked[owner] = msg.Seq
		n.cp.log = append(n.cp.log, logEntry{owner, msg.Seq, paths, time.Now()})
		n.mirrorPending()
	}
	// re-ack duplicates too, the first ack may have been lost
	if sb := n.standby(); sb == "" || sb == msg.From || sb == owner || n.cp.mirrored[owner] >= msg.Seq {
		n.send(msg.From, &Message{Type: MsgCheckpointAck, Owner: msg.Owner, Seq: msg.Seq})
	}
}

// mirrorPending sends the standby each owner's shadow copies it hasn't confirmed yet.
// A new standby has confirmed nothing, so it gets everything, one message per owner.
func (n *Node) mirrorPending() {
	sb := n.standby()
	if sb != n.cp.standby {
		n.cp.standby = sb
		clear(n.cp.mirrored)
	}
	if sb == "" {
		return
	}
	for owner, seq := range n.cp.acked {
		// the standby's own files are already on its disk
		if owner == sb || n.cp.mirrored[owner] >= seq {
			continue
		}
		n.send(sb, &Message{Type: MsgMirror, Owner: owner, Seq: seq, Files: n.shadowOf(owner)})
	}
}

// onMirror stores the orchestrator's copy of one owner's checkpoint, so it outlives the orchestrator.
func (n *Node) onMirror(msg *Message) {
	if msg.From != n.orch {
		return
	}
	if msg.Seq > n.cp.acked[msg.Owner] {
		maps.Copy(n.cp.shadow, msg.Files)
		n.cp.acked[msg.Owner] = msg.Seq
		n.cp.log = append(n.cp.log, logEntry{msg.Owner, msg.Seq, slices.Sorted(maps.Keys(msg.Files)), time.Now()})
	}
	n.send(msg.From, &Message{Type: MsgMirrorAck, Owner: msg.Owner, Seq: msg.Seq})
}

// onMirrorAck notes the standby holds an owner's checkpoint and releases the owner's ack.
func (n *Node) onMirrorAck(msg *Message) {
	if msg.From != n.cp.standby || msg.Seq <= n.cp.mirrored[msg.Owner] {
		return
	}
	n.cp.mirrored[msg.Owner] = msg.Seq
	if msg.Owner != n.id && msg.Seq == n.cp.acked[msg.Owner] {
		n.send(msg.Owner, &Message{Type: MsgCheckpointAck, Seq: msg.Seq})
	}
}
