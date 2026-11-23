// Property 7: orchestrator epochs, takeover and handover.

package agora

import (
	"fmt"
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
