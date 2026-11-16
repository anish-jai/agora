// Checkpoints: owners ship whole files to the orchestrator after each edit, so a new owner can
// restart from the last acked state (backward recovery). The orchestrator keeps them as shadow copies.

package agora

import (
	"os"
	"path/filepath"
	"slices"
	"time"
)

// checkpoints is the peer's outgoing checkpoint and the orchestrator's shadow copies and log, owned by mainLoop.
type checkpoints struct {
	nextSeq int
	unacked *Message // latest checkpoint not acked yet, resent every tick

	shadow map[string][]byte // path -> last acked contents
	acked  map[string]int    // owner -> highest checkpoint seq taken
	log    []logEntry
}

// logEntry is one accepted checkpoint in the orchestrator's append-only log.
type logEntry struct {
	Owner string
	Seq   int
	Paths []string
	At    time.Time
}

// shipCheckpoint sends every file we own to the orchestrator, replacing any older unacked checkpoint.
func (n *Node) shipCheckpoint() {
	if n.isOrch {
		return
	}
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
	n.cp.unacked = &Message{Type: MsgCheckpoint, Seq: n.cp.nextSeq, Files: files}
	n.send(n.orch, n.cp.unacked)
}

// resendCheckpoint retries the unacked checkpoint, the first one or its ack may have been lost.
func (n *Node) resendCheckpoint() {
	if n.cp.unacked != nil {
		n.send(n.orch, n.cp.unacked)
	}
}

// onCheckpointAck clears the pending checkpoint, acks for older ones are ignored.
func (n *Node) onCheckpointAck(msg *Message) {
	if n.cp.unacked != nil && msg.Seq == n.cp.unacked.Seq {
		n.cp.unacked = nil
	}
}

// onCheckpoint stores a member's files as shadow copies and acks, skipping duplicates and stale ones.
func (n *Node) onCheckpoint(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		return
	}
	if msg.Seq > n.cp.acked[msg.From] {
		if n.cp.shadow == nil {
			n.cp.shadow, n.cp.acked = make(map[string][]byte), make(map[string]int)
		}
		var paths []string
		for path, data := range msg.Files {
			// only the current owner may overwrite a shadow copy
			if n.roster[path] == msg.From {
				n.cp.shadow[path] = data
				paths = append(paths, path)
			}
		}
		slices.Sort(paths)
		n.cp.acked[msg.From] = msg.Seq
		n.cp.log = append(n.cp.log, logEntry{msg.From, msg.Seq, paths, time.Now()})
	}
	// re-ack duplicates too, the first ack may have been lost
	n.send(msg.From, &Message{Type: MsgCheckpointAck, Seq: msg.Seq})
}
