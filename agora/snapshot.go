// A read-only copy of one node's view of the room, for dashboards and tests.

package agora

import (
	"maps"
	"slices"
	"time"
)

// Snapshot is one node's view of the room at one moment.
type Snapshot struct {
	ID, Orch, Standby string // Standby: orchestrator only, it alone knows who mirrors it
	IsOrch, Leased    bool   // Leased: may start an edit now
	Epoch, Version    int
	LeaseLeft         time.Duration // peers only, 0 once fenced
	Roster            map[string]string
	Members, Cohort   []string
	Editing           []string // files with an open edit
	Inbox             int      // notices waiting to be read with Inbox
}

// Snapshot returns a copy of this node's current view, the zero Snapshot once closed.
func (n *Node) Snapshot() Snapshot {
	reply := make(chan Snapshot, 1)
	select {
	case n.snapReq <- reply:
	case <-n.done:
		return Snapshot{}
	}
	return <-reply
}

// snapshot copies the loop-owned state into a Snapshot.
func (n *Node) snapshot() Snapshot {
	s := Snapshot{
		ID: n.id, Orch: n.orch, IsOrch: n.isOrch, Leased: n.leased(),
		Epoch: n.epoch, Version: n.version,
		Roster: maps.Clone(n.roster), Members: slices.Clone(n.members), Cohort: slices.Clone(n.cohort),
		Editing: slices.Sorted(maps.Keys(n.edits)), Inbox: len(n.unread),
	}
	if n.isOrch {
		s.Standby = n.standby()
	} else {
		s.LeaseLeft = max(0, time.Until(n.leaseUntil))
	}
	return s
}
