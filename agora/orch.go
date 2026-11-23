// Orchestrator-side handlers: announcing the room, admitting peers, heartbeats and roster publish.

package agora

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"
)

// orchTick announces the room so new laptops can find it, and reaps dead members.
func (n *Node) orchTick() {
	n.t.Broadcast(n.wire(&Message{Type: MsgHello}))
	n.reapDead()
	n.mirrorPending()
}

// reapDead removes members silent too long and hands their files to the live ones.
// A member is dead after DeadMillis of silence; we wait ReassignMillis more so its lease has surely run out.
func (n *Node) reapDead() {
	limit := time.Duration(n.params.DeadMillis+n.params.ReassignMillis) * time.Millisecond
	gone := func(m string) bool { return m != n.id && time.Since(n.lastHeard[m]) > limit }
	if !slices.ContainsFunc(n.members, gone) {
		return
	}
	n.members = slices.DeleteFunc(n.members, gone)
	load := make(map[string]int)
	for _, owner := range n.roster {
		load[owner]++
	}
	for _, path := range slices.Sorted(maps.Keys(n.roster)) {
		if slices.Contains(n.members, n.roster[path]) {
			continue
		}
		live := slices.Clone(n.members)
		slices.SortStableFunc(live, func(a, b string) int { return load[a] - load[b] })
		owner := n.policy.Reassign(path, live)
		load[owner]++
		n.roster[path] = owner
		// peers get the shadow in rosterFor, we have to restore our own copy here
		if data, ok := n.cp.shadow[path]; ok && owner == n.id {
			full := filepath.Join(n.dir, filepath.FromSlash(path))
			os.MkdirAll(filepath.Dir(full), 0755)
			os.WriteFile(full, data, 0644)
		}
	}
	for m := range n.lastHeard {
		if !slices.Contains(n.members, m) {
			delete(n.lastHeard, m)
			delete(n.cp.acked, m)
			delete(n.cp.mirrored, m)
		}
	}
	if !slices.Contains(n.members, n.prevOrch) {
		n.prevOrch = ""
	}
	n.version++
	for _, m := range n.members {
		if m != n.id {
			n.send(m, n.rosterFor(m))
		}
	}
	// we may have inherited files, the standby needs them under our name
	n.shipCheckpoint()
}

// onJoin admits a peer and welcomes it, a repeated JOIN just gets the WELCOME again.
func (n *Node) onJoin(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		n.members = append(n.members, msg.From)
	}
	n.lastHeard[msg.From] = time.Now()
	n.send(msg.From, &Message{Type: MsgWelcome, Members: n.members, Cohort: n.cohort, Roster: n.roster, Version: n.version})
}

// onHeartbeat notes the peer is alive, renews its lease and catches it up if its roster is stale.
func (n *Node) onHeartbeat(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		return
	}
	n.lastHeard[msg.From] = time.Now()
	n.send(msg.From, &Message{Type: MsgHeartbeatAck, Seq: msg.Seq, LeaseMs: n.params.LeaseMillis})
	if msg.Version < n.version {
		n.send(msg.From, n.rosterFor(msg.From))
	}
}

// split assigns every file under dir to the members and publishes the new roster.
func (n *Node) split() error {
	if !n.isOrch {
		return errNotOrch
	}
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
	if n.cohort == nil {
		n.cohort = slices.Sorted(slices.Values(n.members))
	}
	n.version++
	for _, m := range n.members {
		if m != n.id {
			n.send(m, n.rosterFor(m))
		}
	}
	n.shipCheckpoint()
	return nil
}

// rosterFor builds the current roster message carrying the files member owns.
func (n *Node) rosterFor(member string) *Message {
	files := make(map[string][]byte)
	for path, owner := range n.roster {
		if owner != member {
			continue
		}
		// the last acked checkpoint beats our own copy, which may predate the owner's edits
		if data, ok := n.cp.shadow[path]; ok {
			files[path] = data
		} else if data, err := os.ReadFile(filepath.Join(n.dir, filepath.FromSlash(path))); err == nil {
			files[path] = data
		}
	}
	return &Message{Type: MsgRoster, Version: n.version, Roster: n.roster, Members: n.members, Cohort: n.cohort, Files: files}
}
