// Orchestrator takeover. Peers that stop hearing the orchestrator elect a successor for the next epoch.
// A claim needs grants from a majority of the cohort and a peer grants one claim per epoch, so an
// epoch never has two orchestrators.

package agora

import (
	"fmt"
	"slices"
	"time"
)

// claim is our running attempt to become the orchestrator of an epoch.
type claim struct {
	epoch  int
	grants map[string]bool
	handed bool // the orchestrator asked us to take over, so no one waits for it to go silent
	// the newest roster a grantor reported, nil while ours is the newest
	rosterEpoch, version int
	roster               map[string]string
	members              []string
}

// majority is how many cohort members a claim needs, counting the claimer.
func (n *Node) majority() int {
	return len(n.cohort)/2 + 1
}

// electable reports whether we can take part in a takeover, two laptops have no majority after a crash.
func (n *Node) electable() bool {
	return len(n.cohort) >= 3 && slices.Contains(n.cohort, n.id)
}

// orchSilent reports whether the orchestrator has been quiet long enough to count as dead.
func (n *Node) orchSilent() bool {
	return time.Since(n.orchHeard) > time.Duration(n.params.DeadMillis)*time.Millisecond
}

// turnDelay spaces candidates out by id, so the lowest live one is normally unopposed.
func (n *Node) turnDelay() time.Duration {
	turn := 0
	for _, m := range n.cohort {
		if m < n.id && m != n.orch {
			turn++
		}
	}
	return time.Duration(2*turn*n.params.HeartbeatMillis) * time.Millisecond
}

// watchOrch runs on a peer's tick: once the orchestrator is silent it claims the next epoch when its turn comes.
func (n *Node) watchOrch() {
	silent := n.orchSilent() && n.electable()
	if c := n.claim; c != nil {
		if !silent && !c.handed {
			n.claim = nil
		} else {
			// a claim or its grants may have been lost
			n.sendClaim()
		}
	}
	dead := time.Duration(n.params.DeadMillis) * time.Millisecond
	if !silent || time.Now().Before(n.nextClaim) || time.Since(n.orchHeard) < dead+n.turnDelay() {
		return
	}
	n.startClaim(max(n.epoch, n.granted)+1, false)
}

// startClaim claims epoch for ourselves, granting it to ourselves first.
func (n *Node) startClaim(epoch int, handed bool) {
	n.granted, n.grantedTo = epoch, n.id
	n.claim = &claim{epoch: epoch, grants: map[string]bool{n.id: true}, handed: handed, rosterEpoch: n.rosterEpoch, version: n.version}
	n.holdClaims()
	n.sendClaim()
}

// holdClaims gives the claim we just made or granted time to win before we start another.
func (n *Node) holdClaims() {
	n.nextClaim = time.Now().Add(time.Duration(n.params.RequestMillis)*time.Millisecond + n.turnDelay())
}

// sendClaim asks every cohort member that hasn't granted our claim yet.
func (n *Node) sendClaim() {
	for _, m := range n.cohort {
		if !n.claim.grants[m] {
			n.send(m, &Message{Type: MsgTakeover, Seq: n.claim.epoch, RosterEpoch: n.rosterEpoch, Version: n.version})
		}
	}
}

// onTakeover grants a claim for a newer epoch, once per epoch and only if we lost the orchestrator too
// or it named the claimer as its successor. That rule keeps one badly connected peer from deposing a
// healthy orchestrator. An orchestrator votes only for the member it is handing over to.
func (n *Node) onTakeover(msg *Message) {
	vote := n.orchSilent() && n.electable() || msg.From == n.handedTo && msg.Seq == n.handedEpoch
	if n.isOrch {
		h := n.handing
		vote = h != nil && h.asked && msg.From == h.target && msg.Seq == h.epoch
	}
	if !vote || msg.Seq <= n.epoch {
		return
	}
	if msg.Seq > n.granted {
		n.granted, n.grantedTo, n.claim = msg.Seq, msg.From, nil
		n.holdClaims()
	}
	if msg.Seq != n.granted || msg.From != n.grantedTo {
		return
	}
	grant := &Message{Type: MsgGrant, Seq: msg.Seq, RosterEpoch: n.rosterEpoch, Version: n.version}
	if newer(n.rosterEpoch, n.version, msg.RosterEpoch, msg.Version) {
		// the claimer missed a roster we hold
		grant.Roster, grant.Members = n.roster, n.members
	}
	n.send(msg.From, grant)
}

// newer reports whether roster a, given as epoch and version, was published after roster b.
func newer(aEpoch, aVersion, bEpoch, bVersion int) bool {
	return aEpoch > bEpoch || aEpoch == bEpoch && aVersion > bVersion
}

// onGrant counts a grant and takes over once a majority of the cohort is behind the claim.
func (n *Node) onGrant(msg *Message) {
	c := n.claim
	if c == nil || msg.Seq != c.epoch || !slices.Contains(n.cohort, msg.From) {
		return
	}
	c.grants[msg.From] = true
	if msg.Roster != nil && newer(msg.RosterEpoch, msg.Version, c.rosterEpoch, c.version) {
		c.rosterEpoch, c.version, c.roster, c.members = msg.RosterEpoch, msg.Version, msg.Roster, msg.Members
	}
	if len(c.grants) >= n.majority() {
		n.becomeOrch(c.epoch)
	}
}

// becomeOrch makes us the orchestrator of epoch: it adopts the newest roster the grantors reported,
// keeps the checkpoints it mirrored as standby, and announces itself.
func (n *Node) becomeOrch(epoch int) {
	handed := n.claim != nil && n.claim.handed
	if c := n.claim; c != nil && c.roster != nil {
		n.version, n.roster, n.members = c.version, c.roster, c.members
		if !slices.Contains(n.members, n.id) {
			n.members = append(n.members, n.id)
		}
		for path, owner := range n.roster {
			if owner == n.id && n.guards[path] == nil {
				n.restore(path)
			}
		}
		n.syncGuards()
	}
	n.prevOrch = n.orch
	n.isOrch, n.orch, n.epoch, n.rosterEpoch, n.claim = true, n.id, epoch, epoch, nil
	// the lease we held as a peer no longer governs our writes, the majority does
	n.cp.unacked, n.cp.upload, n.leaseUntil = nil, nil, time.Time{}
	clear(n.hbSent)
	// A member cut off with the old orchestrator may hold its lease for DeadMillis + LeaseMillis more,
	// so everyone gets that long, on top of the usual wait, to show up before their files can move.
	p := n.params
	quiet := time.Now().Add(time.Duration(max(0, p.LeaseMillis+p.HeartbeatMillis-p.ReassignMillis)) * time.Millisecond)
	for _, m := range n.members {
		n.lastHeard[m] = quiet
	}
	if handed {
		// the old orchestrator stopped writing before it asked us, so its files are ours without the wait
		for path, owner := range n.roster {
			if owner == n.prevOrch {
				n.roster[path] = n.id
				n.restore(path)
			}
		}
		n.prevOrch = ""
		n.syncGuards()
	}
	n.t.Broadcast(n.wire(&Message{Type: MsgHello}))
	n.publish()
	n.shipCheckpoint()
	n.notify(fmt.Sprintf("%s took over as orchestrator at epoch %d", n.id, epoch))
}
