// Orchestrator-side handlers: announcing the room, admitting peers, heartbeats and roster publish.

package agora

import (
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"
)

// orchTick announces the room so new laptops can find it, reaps dead members and feeds the standby.
// An orchestrator that lost its majority steps aside first, a successor may already exist.
func (n *Node) orchTick() {
	if !n.quorate() {
		n.demote()
		return
	}
	n.t.Broadcast(n.wire(&Message{Type: MsgHello}))
	if n.handing != nil {
		n.stepHandover()
		return
	}
	n.reapDead()
	n.mirrorPending()
}

// quorate reports whether the orchestrator still hears a majority of the cohort, counting itself.
// Rooms under three have no majority to lose and no successor to fear.
func (n *Node) quorate() bool {
	if len(n.cohort) < 3 {
		return true
	}
	heard := 0
	for _, m := range n.cohort {
		if m == n.id || time.Since(n.lastHeard[m]) <= time.Duration(n.params.DeadMillis)*time.Millisecond {
			heard++
		}
	}
	return heard >= n.majority()
}

// demote turns us back into a peer with no lease and no orchestrator, free to follow or elect the next one.
func (n *Node) demote() {
	n.endHandover(errTimeout)
	clear(n.deliveries)
	n.isOrch, n.orch, n.prevOrch, n.cp.standby = false, "", "", ""
	n.orchHeard, n.leaseUntil = time.Time{}, time.Time{}
	clear(n.lastHeard)
	clear(n.cp.mirrored)
}

// reapDead removes members silent too long and hands their files to the live ones.
// A member is dead after DeadMillis of silence; we wait ReassignMillis more so its lease has surely run out.
func (n *Node) reapDead() {
	limit := time.Duration(n.params.DeadMillis+n.params.ReassignMillis) * time.Millisecond
	n.remove(func(m string) bool { return m != n.id && time.Since(n.lastHeard[m]) > limit })
}

// remove drops the members gone picks and hands their files to the live ones.
func (n *Node) remove(gone func(string) bool) {
	if !slices.ContainsFunc(n.members, gone) {
		return
	}
	var left []string
	for _, m := range n.members {
		if gone(m) {
			left = append(left, m)
		}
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
		if n.roster[path] == n.prevOrch {
			// the orchestrator's files stay with the orchestrator
			owner = n.id
		}
		load[owner]++
		n.roster[path] = owner
		// peers get the shadow in rosterFor, we have to restore our own copy here
		if owner == n.id {
			n.restore(path)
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
	n.publish()
	// we may have inherited files, the standby needs them under our name
	n.shipCheckpoint()
	n.notify(strings.Join(left, ", ") + " dropped out, its files were reassigned")
}

// restore writes our shadow copy of path into our own dir, for a file we are taking over.
func (n *Node) restore(path string) {
	if data, ok := n.cp.shadow[path]; ok {
		full := filepath.Join(n.dir, filepath.FromSlash(path))
		os.MkdirAll(filepath.Dir(full), 0755)
		os.WriteFile(full, data, 0644)
	}
}

// onJoin admits a peer and welcomes it, a repeated JOIN just gets the WELCOME again.
// A member that joins with a newer boot restarted and remembers nothing, so its files move right away.
func (n *Node) onJoin(msg *Message) {
	if msg.Seq < n.boots[msg.From] {
		// a late JOIN from before it restarted
		return
	}
	if msg.Seq > n.boots[msg.From] {
		n.remove(func(m string) bool { return m == msg.From })
	}
	n.boots[msg.From] = msg.Seq
	if !slices.Contains(n.members, msg.From) {
		n.members = append(n.members, msg.From)
	}
	n.lastHeard[msg.From] = time.Now()
	n.send(msg.From, &Message{Type: MsgWelcome, Members: n.members, Cohort: n.cohort, Roster: n.roster, Version: n.version})
}

// onHeartbeat notes the peer is alive, renews its lease and catches it up if its roster is stale.
// Without a majority we note it and stay quiet, our leases may no longer be ours to give.
func (n *Node) onHeartbeat(msg *Message) {
	member := slices.Contains(n.members, msg.From)
	if member {
		n.lastHeard[msg.From] = time.Now()
	}
	if !n.quorate() {
		return
	}
	if !member {
		// it was dropped while away, a roster without it tells it to start over
		n.send(msg.From, n.rosterFor(msg.From))
		return
	}
	if msg.From == n.prevOrch {
		// the orchestrator we replaced is back and following us
		n.prevOrch = ""
	}
	n.send(msg.From, &Message{Type: MsgHeartbeatAck, Seq: msg.Seq, LeaseMs: n.params.LeaseMillis})
	if msg.Version < n.version {
		n.send(msg.From, n.rosterFor(msg.From))
	}
}

// split assigns every file to the members and publishes the new roster. Every file means those under dir
// and those in the roster, a successor never held the files peers owned before it took over.
func (n *Node) split() error {
	if !n.isOrch {
		return errNotOrch
	}
	if n.handing != nil {
		return errHandingOver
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
	for path := range n.roster {
		if !slices.Contains(files, path) {
			files = append(files, path)
		}
	}
	old := n.roster
	shared := func(f string) bool { return slices.Contains(n.policy.Shared, f) }
	n.roster = n.policy.Split(slices.DeleteFunc(slices.Clone(files), shared), n.members)
	for _, f := range files {
		if shared(f) {
			n.roster[f] = n.id
		}
	}
	for path, owner := range n.roster {
		// like reassignment, a file new to us starts from its last acked checkpoint
		if owner == n.id && old[path] != n.id {
			n.restore(path)
		}
	}
	if n.cohort == nil {
		n.cohort = slices.Sorted(slices.Values(n.members))
	}
	n.publish()
	n.shipCheckpoint()
	return nil
}

// publish bumps the roster version and sends every peer the roster with the files it owns.
func (n *Node) publish() {
	n.version++
	for _, m := range n.members {
		if m != n.id {
			n.send(m, n.rosterFor(m))
		}
	}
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
