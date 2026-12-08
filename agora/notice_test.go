// Notices: Broadcast reaches every inbox once, Escalate only the orchestrator's, and the orchestrator
// tells everyone when a member drops out.

package agora

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// waitInbox waits until id has want notices waiting, then takes them.
func (r *testRoom) waitInbox(id string, want int) []Notice {
	r.t.Helper()
	n := r.nodes[id]
	waitFor(r.t, 3*time.Second, func() bool { return n.Snapshot().Inbox >= want }, fmt.Sprintf("%d notices at %s", want, id))
	return n.Inbox()
}

// TestBroadcastReachesEveryoneOnce sends notices from a peer and from the orchestrator over a lossy,
// duplicating network: each lands in every inbox exactly once, and Inbox empties as it reads.
func TestBroadcastReachesEveryoneOnce(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 3)
	r.splitAndWait()
	net.SetDropPercent(20)
	net.SetDuplicatePercent(20)
	net.SetMaxDelay(10 * time.Millisecond)
	var want []string
	for i := range 4 {
		from := []string{"p1", "o"}[i%2]
		text := fmt.Sprintf("%s says %d", from, i)
		// a timeout only means the ack is late, the notice is still being resent
		if err := r.nodes[from].Broadcast(text); err != nil && err != errTimeout {
			t.Fatalf("broadcast %q: %v", text, err)
		}
		want = append(want, from+": "+text)
	}

	for _, id := range r.ids {
		got := r.waitInbox(id, len(want))
		// resends and duplicates keep arriving for a while and must not file anything twice
		time.Sleep(time.Duration(4*r.params.HeartbeatMillis) * time.Millisecond)
		got = append(got, r.nodes[id].Inbox()...)
		var texts []string
		for _, n := range got {
			texts = append(texts, n.From+": "+n.Text)
		}
		slices.Sort(texts)
		slices.Sort(want)
		if !slices.Equal(texts, want) {
			t.Fatalf("%s's inbox: got %q, want %q", id, texts, want)
		}
	}
}

// TestEscalateReachesOnlyOrchestrator checks an escalation lands with the orchestrator and nowhere else.
func TestEscalateReachesOnlyOrchestrator(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	r.splitAndWait()
	if err := r.nodes["p1"].Escalate("p2 and I both want db.go"); err != nil {
		t.Fatalf("escalate: %v", err)
	}
	got := r.waitInbox("o", 1)
	if len(got) != 1 || got[0] != (Notice{"p1", "p2 and I both want db.go", true}) {
		t.Fatalf("orchestrator's inbox: got %+v, want the escalation", got)
	}
	time.Sleep(time.Duration(4*r.params.HeartbeatMillis) * time.Millisecond)
	if got := r.nodes["p2"].Inbox(); len(got) != 0 {
		t.Fatalf("p2 got %+v, an escalation is for the orchestrator alone", got)
	}
}

// TestSystemNoticeAndRestartedSender kills a peer, checks the room is told, then restarts it: its first
// notice is new, even though the restarted node counts from its boot again.
func TestSystemNoticeAndRestartedSender(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	r.splitAndWait()
	if err := r.nodes["p2"].Broadcast("before the crash"); err != nil {
		t.Fatalf("broadcast: %v", err)
	}
	r.waitInbox("p1", 1)
	var before int
	p2 := r.nodes["p2"]
	p2.inLoop(func() { before = p2.nextSeq })
	r.kill("p2")
	if got := r.waitInbox("p1", 1); got[0] != (Notice{From: "o", Text: "p2 dropped out, its files were reassigned"}) {
		t.Fatalf("p1's inbox after p2 died: got %+v", got)
	}

	r.restart("p2")
	p2 = r.nodes["p2"]
	var after int
	p2.inLoop(func() { after = p2.nextSeq })
	// otherwise "p2/1" after the restart could be taken for the request "p2/1" from before it
	if after <= before {
		t.Fatalf("restarted p2 numbers requests from %d, want above the %d it reached before", after, before)
	}
	waitFor(t, 2*time.Second, func() bool { return slices.Contains(r.nodes["o"].Members(), "p2") }, "p2 back")
	waitFor(t, 2*time.Second, func() bool { return r.nodes["p2"].Broadcast("after the restart") == nil }, "p2 broadcasting again")
	got := r.waitInbox("p1", 1)
	if got[len(got)-1] != (Notice{From: "p2", Text: "after the restart"}) {
		t.Fatalf("p1's inbox after p2 restarted: got %+v", got)
	}
}
