// Planned handover. An orchestrator that is leaving picks its successor: it copies everything it holds
// to the target, stops writing, and names the target to the room. The target then claims the next
// epoch through the usual majority vote, without anyone waiting for the old orchestrator to go silent.

package agora

import (
	"slices"
	"time"
)

// handoverReq is a Handover call waiting on the main loop.
type handoverReq struct {
	target string
	reply  chan error
}

// handover is our planned transfer of the orchestrator role, in progress.
type handover struct {
	target   string
	epoch    int
	asked    bool // the target has everything and was told to claim, we can no longer back out
	reply    chan error
	deadline time.Time
}

// Handover passes the orchestrator role, and the orchestrator's own files, to target.
// It blocks until target leads the next epoch or the timeout.
func (n *Node) Handover(target string) error {
	reply := make(chan error, 1)
	select {
	case n.handoverReq <- handoverReq{target, reply}:
	case <-n.done:
		return errClosed
	}
	select {
	case err := <-reply:
		return err
	case <-time.After(2 * time.Duration(n.params.RequestMillis) * time.Millisecond):
		return errTimeout
	case <-n.done:
		return errClosed
	}
}

// startHandover freezes what we hold and starts copying it to target.
func (n *Node) startHandover(req handoverReq) {
	var err error
	switch {
	case !n.isOrch:
		err = errNotOrch
	case n.handing != nil:
		err = errHandingOver
	case req.target == n.id || !slices.Contains(n.cohort, req.target) || !slices.Contains(n.members, req.target):
		err = errNotMember
	case len(n.edits) > 0:
		err = errEditing
	}
	if err != nil {
		req.reply <- err
		return
	}
	n.handing = &handover{target: req.target, epoch: n.epoch + 1, reply: req.reply}
	n.handing.deadline = n.handoverDeadline()
	// our own files go into the shadow copies, and the target is the standby from here on
	n.shipCheckpoint()
}

// handoverDeadline is how long one phase of a handover may take.
func (n *Node) handoverDeadline() time.Time {
	return time.Now().Add(time.Duration(n.params.RequestMillis) * time.Millisecond)
}

// stepHandover runs on the orchestrator's tick: finish the copy, then keep naming the target until it leads.
func (n *Node) stepHandover() {
	h := n.handing
	if !h.asked {
		n.mirrorPending()
		for owner, seq := range n.cp.acked {
			if owner != h.target && n.cp.mirrored[owner] < seq {
				if time.Now().After(h.deadline) {
					// nothing was promised yet, so we simply carry on as orchestrator
					n.endHandover(errTimeout)
				}
				return
			}
		}
		h.asked, h.deadline = true, n.handoverDeadline()
	}
	if time.Now().After(h.deadline) {
		// the target may lead already and own our files, so we step aside and let the room elect
		n.demote()
		return
	}
	for _, m := range n.members {
		if m != n.id {
			n.send(m, &Message{Type: MsgHandover, Seq: h.epoch, Owner: h.target})
		}
	}
}

// endHandover answers the Handover call, if one is in progress.
func (n *Node) endHandover(err error) {
	if n.handing != nil {
		n.handing.reply <- err
		n.handing = nil
	}
}

// onHandover notes who our orchestrator named as its successor, and claims the epoch if it named us.
func (n *Node) onHandover(msg *Message) {
	if msg.From != n.orch || msg.Seq <= n.epoch {
		return
	}
	n.handedTo, n.handedEpoch = msg.Owner, msg.Seq
	if msg.Owner == n.id && n.granted < msg.Seq && slices.Contains(n.cohort, n.id) {
		n.startClaim(msg.Seq, true)
	}
}
