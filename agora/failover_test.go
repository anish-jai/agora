// Property 7: orchestrator epochs, takeover and handover.

package agora

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/cmu440/agoranet"
)

// epochOf reads a node's epoch on its own loop.
func epochOf(n *Node) int {
	var e int
	n.inLoop(func() { e = n.epoch })
	return e
}

// TestEpochStaleOrchestratorIgnored moves a peer to epoch 1 and checks the epoch 0 orchestrator can no longer reach it.
func TestEpochStaleOrchestratorIgnored(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	version, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p1")
	p1 := r.nodes["p1"]
	p1.inLoop(func() { p1.epoch = 1 })

	// a second split publishes a newer roster from the stale orchestrator
	if err := r.nodes["o"].Split(); err != nil {
		t.Fatalf("second split: %v", err)
	}
	// its heartbeat acks are stale too, so the lease runs out
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce("p1", path, "edit\n") == errLeaseExpired
	}, "p1 fenced once stale acks stop counting")
	if v, _ := p1.Roster(); v != version {
		t.Fatalf("p1 took roster version %d from a stale orchestrator, want to stay on %d", v, version)
	}
}

// TestPeerAdoptsHigherEpoch bumps the orchestrator's epoch and checks peers follow and keep their leases.
func TestPeerAdoptsHigherEpoch(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p1")
	o := r.nodes["o"]
	o.inLoop(func() { o.epoch = 1 })
	waitFor(t, 2*time.Second, func() bool {
		return epochOf(r.nodes["p1"]) == 1 && epochOf(r.nodes["p2"]) == 1
	}, "peers on epoch 1")

	// two lease periods, so edits only keep working if acks at the new epoch renew the lease
	deadline := time.Now().Add(time.Duration(2*r.params.LeaseMillis) * time.Millisecond)
	for i := 0; time.Now().Before(deadline); i++ {
		if err := r.editOnce("p1", path, fmt.Sprintf("edit %d\n", i)); err != nil {
			t.Fatalf("edit %d after the epoch change: %v", i, err)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestTakeoverLowestIdWins kills the orchestrator and checks p1 leads epoch 1 and the room works under it.
func TestTakeoverLowestIdWins(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 4)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p3")
	r.kill("o")
	if orch, epoch := r.waitOrch(1); orch != "p1" || epoch != 1 {
		t.Fatalf("after o died: orchestrator %s at epoch %d, want p1 at epoch 1", orch, epoch)
	}

	// the new orchestrator renews leases and takes checkpoints
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce("p3", path, "after takeover\n") == nil
	}, "p3 editing under the new orchestrator")
	waitCheckpointAcked(t, r, "p3")
	// and it reaps the old one like any dead member
	waitFor(t, 3*time.Second, func() bool {
		return !slices.Contains(r.nodes["p1"].Members(), "o")
	}, "o dropped from members")
	version, roster := r.nodes["p1"].Roster()
	r.waitRoster(version, roster)
	for path, owner := range roster {
		if owner == "o" {
			t.Fatalf("%s still owned by the dead orchestrator", path)
		}
	}
}

// TestTakeoverNextCandidateCovers kills the orchestrator and the first candidate, so p2 has to step up.
func TestTakeoverNextCandidateCovers(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 4)
	r.splitAndWait()
	r.kill("o")
	r.kill("p1")
	if orch, _ := r.waitOrch(1); orch != "p2" {
		t.Fatalf("after o and p1 died: orchestrator %s, want p2", orch)
	}
}

// TestGrantOncePerEpoch hands one peer two claims for the same epoch and checks only the first is granted.
func TestGrantOncePerEpoch(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 3)
	r.splitAndWait()
	p3 := r.nodes["p3"]
	var epoch int
	var to string
	p3.inLoop(func() {
		p3.orchHeard = time.Now().Add(-time.Hour)
		p3.handle(&Message{Type: MsgTakeover, From: "p1", Seq: 1})
		p3.handle(&Message{Type: MsgTakeover, From: "p2", Seq: 1})
		epoch, to = p3.granted, p3.grantedTo
	})
	if epoch != 1 || to != "p1" {
		t.Fatalf("p3 granted epoch %d to %q, want epoch 1 to p1 only", epoch, to)
	}
}

// TestNoGrantWhileOrchestratorHeard checks a peer that still hears the orchestrator refuses a claim.
func TestNoGrantWhileOrchestratorHeard(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 3)
	r.splitAndWait()
	p3 := r.nodes["p3"]
	var epoch int
	p3.inLoop(func() {
		p3.orchHeard = time.Now()
		p3.handle(&Message{Type: MsgTakeover, From: "p1", Seq: 1})
		epoch = p3.granted
	})
	if epoch != 0 {
		t.Fatalf("p3 granted epoch %d while it still hears the orchestrator", epoch)
	}

	// a peer cut off on its own claims forever and never wins
	r.net.Partition([]string{"o", "p2", "p3"}, []string{"p1"})
	time.Sleep(time.Duration(2*r.params.DeadMillis) * time.Millisecond)
	if orch := r.orchestrator(); orch != "o" {
		t.Fatalf("orchestrator is %q after p1 alone lost contact, want o", orch)
	}
}

// TestCompetingClaimsOneWinner runs a takeover on a lossy network and checks no epoch ever has two orchestrators.
func TestCompetingClaimsOneWinner(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	r.splitAndWait()
	net.SetDropPercent(20)
	net.SetDuplicatePercent(10)
	net.SetMaxDelay(10 * time.Millisecond)
	r.kill("o")

	// orchestrator fails the test the moment two nodes lead one epoch
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		r.orchestrator()
		time.Sleep(5 * time.Millisecond)
	}
	if orch, epoch := r.waitOrch(1); orch == "" {
		t.Fatalf("no orchestrator at epoch %d after a lossy takeover", epoch)
	}
}
