// Notices. Broadcast reaches every member through the orchestrator, which resends each notice until every
// member acks it; Escalate reaches the orchestrator alone, for it to resolve. A notice is keyed by its
// sender and Seq, so resends and duplicates land in an inbox once. A notice the orchestrator is still
// handing out when it fails may not reach everyone.

package agora

import (
	"fmt"
	"slices"
	"time"
)

// Notice is one message in a node's inbox.
type Notice struct {
	From, Text string
	Escalated  bool // sent to the orchestrator alone
}

// noticeReq is a Broadcast or Escalate call waiting on the main loop.
type noticeReq struct {
	text     string
	escalate bool
	reply    chan error
}

// pendingNotice is a notice of ours we resend until the orchestrator acks it.
type pendingNotice struct {
	msg   *Message
	reply chan error
}

// delivery is a notice the orchestrator resends to the members that haven't acked it yet.
type delivery struct {
	msg *Message
	to  map[string]bool
}

// Broadcast sends text to every member's inbox, blocking until the orchestrator has taken it on.
func (n *Node) Broadcast(text string) error {
	return n.notice(text, false)
}

// Escalate sends text to the orchestrator's inbox alone, blocking until it arrives.
func (n *Node) Escalate(text string) error {
	return n.notice(text, true)
}

// notice hands a Broadcast or Escalate to the main loop and waits for the orchestrator's ack.
// After errTimeout the notice is still being resent.
func (n *Node) notice(text string, escalate bool) error {
	reply := make(chan error, 1)
	select {
	case n.noticeReq <- noticeReq{text, escalate, reply}:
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

// Inbox returns the notices received since the last call, oldest first.
func (n *Node) Inbox() []Notice {
	reply := make(chan []Notice, 1)
	select {
	case n.inboxReq <- reply:
	case <-n.done:
		return nil
	}
	return <-reply
}

// startNotice posts our notice if we lead, or sends it to the orchestrator.
func (n *Node) startNotice(req noticeReq) {
	n.nextSeq++
	if n.isOrch {
		n.post(n.id, n.nextSeq, req.text, req.escalate)
		req.reply <- nil
		return
	}
	t := MsgNotice
	if req.escalate {
		t = MsgEscalate
	}
	p := &pendingNotice{&Message{Type: t, Seq: n.nextSeq, Text: req.text}, req.reply}
	n.notices[n.nextSeq] = p
	n.send(n.orch, p.msg)
}

// notify posts a notice from the orchestrator itself, about something every member should hear.
func (n *Node) notify(text string) {
	n.nextSeq++
	n.post(n.id, n.nextSeq, text, false)
}

// receive puts a notice in our inbox unless it is already there.
func (n *Node) receive(from string, seq int, text string, escalate bool) bool {
	key := fmt.Sprintf("%s/%d", from, seq)
	if n.heard[key] {
		return false
	}
	n.heard[key] = true
	n.unread = append(n.unread, Notice{from, text, escalate})
	return true
}

// post takes in a notice on the orchestrator and, unless escalated, starts handing it to every member.
func (n *Node) post(from string, seq int, text string, escalate bool) {
	if !n.receive(from, seq, text, escalate) || escalate {
		return
	}
	d := &delivery{&Message{Type: MsgNotice, Owner: from, Seq: seq, Text: text}, make(map[string]bool)}
	for _, m := range n.members {
		if m != n.id {
			d.to[m] = true
			n.send(m, d.msg)
		}
	}
	n.deliveries[fmt.Sprintf("%s/%d", from, seq)] = d
}

// retryNotices resends our unacked notices, and on the orchestrator the deliveries members haven't acked.
func (n *Node) retryNotices() {
	for _, p := range n.notices {
		n.send(n.orch, p.msg)
	}
	for key, d := range n.deliveries {
		for m := range d.to {
			// a member that left will never ack
			if !slices.Contains(n.members, m) {
				delete(d.to, m)
			} else {
				n.send(m, d.msg)
			}
		}
		if len(d.to) == 0 {
			delete(n.deliveries, key)
		}
	}
}

// onNotice takes in a member's notice on the orchestrator and acks it, a resend is acked again.
func (n *Node) onNotice(msg *Message) {
	if !slices.Contains(n.members, msg.From) {
		return
	}
	n.post(msg.From, msg.Seq, msg.Text, msg.Type == MsgEscalate)
	n.send(msg.From, &Message{Type: MsgNoticeAck, Seq: msg.Seq})
}

// onDelivery files a notice the orchestrator handed us and acks it.
func (n *Node) onDelivery(msg *Message) {
	n.receive(msg.Owner, msg.Seq, msg.Text, false)
	n.send(msg.From, &Message{Type: MsgNoticeAck, Owner: msg.Owner, Seq: msg.Seq})
}

// onDelivered notes a member has a notice, the orchestrator stops resending it there.
func (n *Node) onDelivered(msg *Message) {
	if d := n.deliveries[fmt.Sprintf("%s/%d", msg.Owner, msg.Seq)]; d != nil {
		delete(d.to, msg.From)
	}
}

// onNoticeAck completes our Broadcast or Escalate, a duplicate ack finds nothing and is dropped.
func (n *Node) onNoticeAck(msg *Message) {
	if p := n.notices[msg.Seq]; p != nil {
		delete(n.notices, msg.Seq)
		p.reply <- nil
	}
}
