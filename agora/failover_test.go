// Property 7: orchestrator epochs, takeover and handover.

package agora

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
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

// restart brings id back as a fresh process with an empty dir, the way a crashed laptop returns.
func (r *testRoom) restart(id string) {
	r.net.Revive(id)
	r.dirs[id] = r.t.TempDir()
	r.nodes[id] = NewNode(id, r.net.Endpoint(id), r.dirs[id], false, r.params, DefaultPolicy(), r.wlog)
}

// isOrchestrator reads on id's own loop whether it currently leads.
func (r *testRoom) isOrchestrator(id string) bool {
	var is bool
	n := r.nodes[id]
	n.inLoop(func() { is = n.isOrch })
	return is
}

// TestSuccessorAdoptsHighestRoster makes the first candidate miss a roster and checks the takeover builds on it anyway.
func TestSuccessorAdoptsHighestRoster(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	r.splitAndWait()
	net.Partition([]string{"o", "p2", "p3", "p4"}, []string{"p1"})
	if err := r.nodes["o"].Split(); err != nil {
		t.Fatalf("second split: %v", err)
	}
	missed, _ := r.nodes["o"].Roster()
	waitFor(t, 2*time.Second, func() bool {
		for _, id := range []string{"p2", "p3", "p4"} {
			if v, _ := r.nodes[id].Roster(); v != missed {
				return false
			}
		}
		return true
	}, "everyone but p1 on the second roster")
	r.kill("o")
	net.Heal()

	orch, _ := r.waitOrch(1)
	if v, _ := r.nodes[orch].Roster(); v <= missed {
		t.Fatalf("successor %s published roster version %d, want above %d which p1 never saw", orch, v, missed)
	}
}

// TestSuccessorKeepsMirroredCheckpoints kills the orchestrator and an owner together. The successor has
// only its mirror to go on, and must sit out the quiet period before the dead owner's file can move.
func TestSuccessorKeepsMirroredCheckpoints(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 4)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p3")
	const want = "acked before the crash\n"
	editFile(t, r, "p3", path, want)
	waitCheckpointAcked(t, r, "p3")
	r.kill("o")
	r.kill("p3")

	orch, _ := r.waitOrch(1)
	tookOver := time.Now()
	if got := shadowOf(r, orch, path); got != want {
		t.Fatalf("successor %s's copy of %s: got %q, want the acked checkpoint %q", orch, path, got, want)
	}
	var heir string
	waitFor(t, 5*time.Second, func() bool {
		heir = r.nodes[orch].Owner(path)
		return heir != "p3" && r.readFile(heir, path) == want
	}, path+" at a live owner with the acked checkpoint")
	// p3 might have been cut off with the old orchestrator and still holding its lease
	if quiet := time.Duration(r.params.LeaseMillis) * time.Millisecond; time.Since(tookOver) < quiet {
		t.Fatalf("%s moved %v after the takeover, want at least the lease %v", path, time.Since(tookOver), quiet)
	}
}

// TestOrchestratorFencedWithoutMajority cuts the orchestrator off with one peer and checks both stop
// writing while the majority side carries on under a successor.
func TestOrchestratorFencedWithoutMajority(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	_, roster := r.splitAndWait()
	net.Partition([]string{"o", "p1"}, []string{"p2", "p3", "p4"})
	for _, id := range []string{"o", "p1"} {
		path := ownedBy(t, roster, id)
		waitFor(t, 3*time.Second, func() bool {
			return r.editOnce(id, path, "minority\n") == errLeaseExpired
		}, id+" fenced on the minority side")
	}
	if r.isOrchestrator("o") {
		t.Fatalf("o still acts as orchestrator without a majority")
	}
	waitFor(t, 3*time.Second, func() bool { return r.orchestrator() == "p2" }, "p2 leading the majority side")

	path := ownedBy(t, roster, "p3")
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce("p3", path, "majority\n") == nil
	}, "p3 editing under the successor")
	if err := r.wlog.CheckSingleWriter(); err != nil {
		t.Fatalf("single writer: %v", err)
	}
	if err := r.wlog.CheckFenced(); err != nil {
		t.Fatalf("fenced: %v", err)
	}
}

// TestOldOrchestratorReturnsBeforeReap heals the partition right after the takeover: the old orchestrator
// follows the new one as a peer and keeps the files nobody had reassigned yet.
func TestOldOrchestratorReturnsBeforeReap(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "o")
	net.Partition([]string{"o"}, []string{"p1", "p2", "p3", "p4"})
	waitFor(t, 3*time.Second, func() bool { return r.orchestrator() == "p1" }, "p1 taking over")
	net.Heal()

	if orch, _ := r.waitOrch(1); orch != "p1" {
		t.Fatalf("orchestrator after healing: %s, want p1", orch)
	}
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce("o", path, "back as a peer\n") == nil
	}, "o editing its own file under p1")
	if owner := r.nodes["p1"].Owner(path); owner != "o" {
		t.Fatalf("%s owned by %q, want o to have kept it", path, owner)
	}
}

// TestOldOrchestratorRejoinsAsPeer heals only after the successor gave up on the old orchestrator:
// its files are with the successor, and it starts over owning nothing.
func TestOldOrchestratorRejoinsAsPeer(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "o")
	net.Partition([]string{"o"}, []string{"p1", "p2", "p3", "p4"})
	waitFor(t, 5*time.Second, func() bool {
		return r.orchestrator() == "p1" && !slices.Contains(r.nodes["p1"].Members(), "o")
	}, "p1 taking over and dropping o")
	net.Heal()

	r.waitOrch(1)
	waitFor(t, 3*time.Second, func() bool {
		return slices.Contains(r.nodes["p1"].Members(), "o") && slices.Contains(r.nodes["o"].Members(), "o")
	}, "o rejoined")
	version, roster := r.nodes["p1"].Roster()
	r.waitRoster(version, roster)
	for p, owner := range roster {
		if owner == "o" {
			t.Fatalf("%s owned by the old orchestrator after it started over", p)
		}
	}
	if roster[path] != "p1" {
		t.Fatalf("%s owned by %q, want the successor p1 to hold the old orchestrator's file", path, roster[path])
	}
	if got := r.readFile("p1", path); got != seedFiles[path] {
		t.Fatalf("%s at p1: got %q, want %q", path, got, seedFiles[path])
	}
}

// TestRestartedMemberReassignedAtOnce restarts a peer before the dead timer runs and checks its files move without waiting.
func TestRestartedMemberReassignedAtOnce(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	const want = "before the restart\n"
	editFile(t, r, "p2", path, want)
	waitCheckpointAcked(t, r, "p2")

	r.kill("p2")
	r.restart("p2")
	start := time.Now()
	var heir string
	waitFor(t, 2*time.Second, func() bool {
		heir = r.nodes["o"].Owner(path)
		return heir != "p2"
	}, path+" moved off the restarted p2")
	if limit := time.Duration(r.params.DeadMillis) * time.Millisecond; time.Since(start) > limit {
		t.Fatalf("%s moved %v after the restart, want it without the dead timer's %v", path, time.Since(start), limit)
	}
	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	if got := r.readFile(heir, path); got != want {
		t.Fatalf("%s at new owner %s: got %q, want the last checkpoint %q", path, heir, got, want)
	}
	for p, owner := range roster {
		if owner == "p2" {
			t.Fatalf("restarted p2 owns %s, want nothing", p)
		}
	}
}

// TestDroppedPeerRejoins cuts a peer off until it is dropped, then heals: it starts over and joins again.
func TestDroppedPeerRejoins(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p1")
	net.Partition([]string{"o", "p1"}, []string{"p2"})
	waitFor(t, 3*time.Second, func() bool {
		return !slices.Contains(r.nodes["o"].Members(), "p2")
	}, "p2 dropped")
	net.Heal()

	waitFor(t, 3*time.Second, func() bool {
		return slices.Contains(r.nodes["o"].Members(), "p2") && slices.Contains(r.nodes["p2"].Members(), "p2")
	}, "p2 rejoined")
	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	for p, owner := range roster {
		if owner == "p2" {
			t.Fatalf("rejoined p2 owns %s, want nothing", p)
		}
	}
	if got, err := r.nodes["p2"].Read(path); err != nil || string(got) != seedFiles[path] {
		t.Fatalf("rejoined p2 reading %s: got %q, %v", path, got, err)
	}
}

// TestNoMajorityDegraded kills a majority: nobody can take over, edits stop when leases run out, reads go on.
func TestNoMajorityDegraded(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 4)
	version, roster := r.splitAndWait()
	for _, id := range []string{"p2", "p3", "p4"} {
		r.kill(id)
	}
	for _, id := range []string{"o", "p1"} {
		path := ownedBy(t, roster, id)
		waitFor(t, 3*time.Second, func() bool {
			return r.editOnce(id, path, "degraded\n") == errLeaseExpired
		}, id+" unable to edit without a majority")
	}

	// long enough for a reassignment or a takeover, had either been allowed
	p := r.params
	time.Sleep(time.Duration(2*(p.DeadMillis+p.ReassignMillis)) * time.Millisecond)
	if orch := r.orchestrator(); orch != "" {
		t.Fatalf("%s leads a room with no majority", orch)
	}
	for _, id := range []string{"o", "p1"} {
		if v, _ := r.nodes[id].Roster(); v != version {
			t.Fatalf("%s moved to roster version %d without a majority, want %d", id, v, version)
		}
	}
	if _, err := r.nodes["o"].Read(ownedBy(t, roster, "p1")); err != nil {
		t.Fatalf("o reading p1's file in degraded mode: %v", err)
	}
	if _, err := r.nodes["p1"].Read(ownedBy(t, roster, "o")); err != nil {
		t.Fatalf("p1 reading o's file in degraded mode: %v", err)
	}
}

// TestPlannedHandover hands the role to p2 while p1 keeps editing: p2 leads the next epoch with the old
// orchestrator's files, nothing acked is lost, and p1 is never refused an edit.
func TestPlannedHandover(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	own, path := ownedBy(t, roster, "o"), ownedBy(t, roster, "p1")
	const want = "the orchestrator's last edit\n"
	editFile(t, r, "o", own, want)

	stop, edited := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(edited)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := r.editOnce("p1", path, fmt.Sprintf("edit %d\n", i)); err != nil {
				t.Errorf("p1 edit %d during the handover: %v", i, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()
	if err := r.nodes["o"].Handover("p2"); err != nil {
		t.Fatalf("handover: %v", err)
	}
	if orch, epoch := r.waitOrch(1); orch != "p2" || epoch != 1 {
		t.Fatalf("after the handover: orchestrator %s at epoch %d, want p2 at epoch 1", orch, epoch)
	}
	// a lease period under the new orchestrator, so edits only pass if it renews p1's lease
	time.Sleep(time.Duration(r.params.LeaseMillis) * time.Millisecond)
	close(stop)
	<-edited

	version, roster := r.nodes["p2"].Roster()
	r.waitRoster(version, roster)
	if roster[own] != "p2" {
		t.Fatalf("%s owned by %q after the handover, want the new orchestrator p2", own, roster[own])
	}
	if got := r.readFile("p2", own); got != want {
		t.Fatalf("%s at p2: got %q, want %q", own, got, want)
	}
	if err := r.wlog.CheckSingleWriter(); err != nil {
		t.Fatalf("single writer: %v", err)
	}
	if err := r.wlog.CheckFenced(); err != nil {
		t.Fatalf("fenced: %v", err)
	}
}

// TestHandoverTwoNodeRoom checks the one way a room of two can change orchestrators.
func TestHandoverTwoNodeRoom(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 1)
	_, roster := r.splitAndWait()
	own := ownedBy(t, roster, "o")
	if err := r.nodes["o"].Handover("p1"); err != nil {
		t.Fatalf("handover: %v", err)
	}
	if orch, _ := r.waitOrch(1); orch != "p1" {
		t.Fatalf("after the handover: orchestrator %s, want p1", orch)
	}
	version, roster := r.nodes["p1"].Roster()
	r.waitRoster(version, roster)
	if roster[own] != "p1" || r.readFile("p1", own) != seedFiles[own] {
		t.Fatalf("%s owned by %q with %q, want p1 holding %q", own, roster[own], r.readFile("p1", own), seedFiles[own])
	}
}

// TestHandoverToDeadTargetTimesOut hands over to a peer that just died: the orchestrator gives up and carries on.
func TestHandoverToDeadTargetTimesOut(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	own := ownedBy(t, roster, "o")
	if err := r.nodes["o"].Handover("nobody"); err != errNotMember {
		t.Fatalf("handover to a stranger: got %v, want errNotMember", err)
	}
	r.kill("p2")
	if err := r.nodes["o"].Handover("p2"); err != errTimeout {
		t.Fatalf("handover to dead p2: got %v, want errTimeout", err)
	}
	if !r.isOrchestrator("o") {
		t.Fatalf("o gave up the role after a failed handover")
	}
	if err := r.editOnce("o", own, "still the orchestrator\n"); err != nil {
		t.Fatalf("o editing after the failed handover: %v", err)
	}
}

// TestSuccessorGetsMirrorFromStandby makes a peer other than the standby win the election, and checks
// the standby hands over what it mirrored, here the dead orchestrator's last edit.
func TestSuccessorGetsMirrorFromStandby(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 4)
	_, roster := r.splitAndWait()
	own := ownedBy(t, roster, "o")
	const want = "only the standby has this\n"
	editFile(t, r, "o", own, want)
	waitFor(t, 2*time.Second, func() bool { return shadowOf(r, "p1", own) == want }, "standby p1 holding o's edit")
	// everyone else has already promised away the epochs p1 will claim first
	for _, id := range []string{"p2", "p3", "p4"} {
		n := r.nodes[id]
		n.inLoop(func() { n.granted = 3 })
	}
	r.kill("o")

	orch, _ := r.waitOrch(1)
	if orch == "p1" {
		t.Fatalf("the standby p1 won, the test needs another successor")
	}
	var heir string
	waitFor(t, 5*time.Second, func() bool {
		heir = r.nodes[orch].Owner(own)
		return heir != "o" && r.readFile(heir, own) == want
	}, own+" at a live owner with the orchestrator's last edit")
	if heir != orch {
		t.Fatalf("%s went to %s, want the successor %s", own, heir, orch)
	}
}

// TestSplitAfterTakeoverKeepsEveryFile splits again under a successor that never held most files on its
// disk: every file stays in the roster and lands with its new owner holding the last acked contents.
func TestSplitAfterTakeoverKeepsEveryFile(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	want := make(map[string]string)
	for path, owner := range roster {
		want[path] = "edited by " + owner + "\n"
		editFile(t, r, owner, path, want[path])
	}
	waitCheckpointAcked(t, r, "p1")
	waitCheckpointAcked(t, r, "p2")
	r.kill("o")
	orch, _ := r.waitOrch(1)
	waitFor(t, 5*time.Second, func() bool {
		return !slices.Contains(r.nodes[orch].Members(), "o")
	}, "o dropped")
	r.waitAgreed()

	if err := r.nodes[orch].Split(); err != nil {
		t.Fatalf("split under %s: %v", orch, err)
	}
	roster = r.waitAgreed()
	if len(roster) != len(seedFiles) {
		t.Fatalf("roster has %d files after splitting again, want all %d: %v", len(roster), len(seedFiles), roster)
	}
	for path, owner := range roster {
		if got := r.readFile(owner, path); got != want[path] {
			t.Fatalf("%s at %s after splitting again: got %q, want %q", path, owner, got, want[path])
		}
	}
}
