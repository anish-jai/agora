// Orchestrator-side handlers: announcing the room, admitting peers, heartbeats and roster publish.

package agora

import (
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// orchTick announces the room so new laptops can find it.
func (n *Node) orchTick() {
	n.t.Broadcast(n.wire(&Message{Type: MsgHello}))
}

// onJoin admits a peer and welcomes it, a repeated JOIN just gets the WELCOME again.
func (n *Node) onJoin(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		n.members = append(n.members, msg.From)
	}
	n.lastHeard[msg.From] = time.Now()
	n.send(msg.From, &Message{Type: MsgWelcome, Members: n.members, Roster: n.roster, Version: n.version})
}

// onHeartbeat notes the peer is alive, renews its lease and catches it up if its roster is stale.
func (n *Node) onHeartbeat(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		return
	}
	n.lastHeard[msg.From] = time.Now()
	n.send(msg.From, &Message{Type: MsgHeartbeatAck, LeaseMs: n.params.LeaseMillis})
	if msg.Version < n.version {
		n.send(msg.From, n.rosterFor(msg.From))
	}
}

// split assigns every file under dir to the members and publishes the new roster.
func (n *Node) split() error {
	var files []string
	err := filepath.WalkDir(n.dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil || !d.Type().IsRegular() {
			return err
		}
		rel, err := filepath.Rel(n.dir, path)
		if err != nil {
			return err
		}
		files = append(files, filepath.ToSlash(rel))
		return nil
	})
	if err != nil {
		return err
	}
	n.roster = n.policy.Split(files, n.members)
	n.version++
	for _, m := range n.members {
		if m != n.id {
			n.send(m, n.rosterFor(m))
		}
	}
	return nil
}

// rosterFor builds the current roster message carrying the files member owns.
func (n *Node) rosterFor(member string) *Message {
	files := make(map[string][]byte)
	for path, owner := range n.roster {
		if owner != member {
			continue
		}
		if data, err := os.ReadFile(filepath.Join(n.dir, filepath.FromSlash(path))); err == nil {
			files[path] = data
		}
	}
	return &Message{Type: MsgRoster, Version: n.version, Roster: n.roster, Members: n.members, Files: files}
}
