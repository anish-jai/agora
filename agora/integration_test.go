// Integration tests: several features together through the public API, under faults, judged by the
// write log's property checkers and by what the survivors hold at the end.

package agora

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// waitHeir waits until path has left its old owner and the new one knows it, and returns the new owner.
func (r *testRoom) waitHeir(path, old string) string {
	r.t.Helper()
	var heir string
	waitFor(r.t, 5*time.Second, func() bool {
		heir = r.nodes[r.orchestrator()].Owner(path)
		return heir != old && r.nodes[heir] != nil && r.nodes[heir].Owner(path) == heir
	}, path+" reassigned away from "+old)
	return heir
}

// waitAgreed waits until every running node holds the orchestrator's current roster and returns it.
func (r *testRoom) waitAgreed() map[string]string {
	r.t.Helper()
	version, roster := r.nodes[r.orchestrator()].Roster()
	r.waitRoster(version, roster)
	return roster
}

// editUntilFenced keeps id editing path until its lease runs out, and closes the returned channel then.
func (r *testRoom) editUntilFenced(id, path string) chan struct{} {
	fenced := make(chan struct{})
	edit := r.editor(id)
	go func() {
		defer close(fenced)
		deadline := time.Now().Add(5 * time.Second)
		for i := 0; time.Now().Before(deadline); i++ {
			err := edit(path, fmt.Sprintf("%s stale %d\n", id, i))
			if err == errLeaseExpired {
				return
			}
			if err != nil {
				r.t.Errorf("%s edit on the cut-off side: %v", id, err)
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		r.t.Errorf("%s was never fenced", id)
	}()
	return fenced
}

// checkLog runs every write log checker.
func (r *testRoom) checkLog() {
	r.t.Helper()
	if err := r.wlog.CheckSingleWriter(); err != nil {
		r.t.Fatalf("single writer: %v", err)
	}
	if err := r.wlog.CheckFenced(); err != nil {
		r.t.Fatalf("fenced: %v", err)
	}
	if err := r.wlog.CheckExactlyOnce(); err != nil {
		r.t.Fatalf("exactly once: %v", err)
	}
}

// TestIntegrationSprintCheck runs the three Sprint 2 scenarios in one room: an owner killed mid-edit,
// an owner partitioned while both sides write, and the orchestrator killed mid-lease.
func TestIntegrationSprintCheck(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	_, roster := r.splitAndWait()

	// an owner dies between BeginEdit and EndEdit: the heir starts from the last acked checkpoint
	midEdit := ownedBy(t, roster, "p2")
	editFile(t, r, "p2", midEdit, "acked\n")
	waitCheckpointAcked(t, r, "p2")
	if err := r.nodes["p2"].BeginEdit(midEdit); err != nil {
		t.Fatalf("p2 begin edit: %v", err)
	}
	os.WriteFile(filepath.Join(r.dirs["p2"], filepath.FromSlash(midEdit)), []byte("half writ"), 0644)
	r.kill("p2")
	if heir := r.waitHeir(midEdit, "p2"); r.readFile(heir, midEdit) != "acked\n" {
		t.Fatalf("%s at heir %s: got %q, want the last acked checkpoint", midEdit, heir, r.readFile(heir, midEdit))
	}

	// an owner is cut off while it keeps writing: it is fenced before the new owner's first write
	cut := ownedBy(t, roster, "p3")
	net.Partition([]string{"o", "p1", "p4"}, []string{"p3"})
	fenced := r.editUntilFenced("p3", cut)
	heir := r.waitHeir(cut, "p3")
	for i := range 3 {
		if err := r.editOnce(heir, cut, fmt.Sprintf("fresh %d\n", i)); err != nil {
			t.Fatalf("new owner %s edit %d: %v", heir, i, err)
		}
	}
	<-fenced
	net.Heal()
	waitFor(t, 5*time.Second, func() bool {
		return slices.Contains(r.nodes["o"].Members(), "p3") && slices.Contains(r.nodes["p3"].Members(), "p3")
	}, "p3 back in the room")

	// the orchestrator dies mid-lease: one successor, the room carries on, its files survive
	own := ownedBy(t, roster, "o")
	editFile(t, r, "o", own, "the orchestrator's edit\n")
	waitFor(t, 2*time.Second, func() bool {
		return shadowOf(r, "p1", own) == "the orchestrator's edit\n"
	}, "standby holding the orchestrator's edit")
	r.kill("o")
	// p3 claimed epochs while it was cut off, so the winner need not be p1 nor the epoch 1
	orch, _ := r.waitOrch(1)
	if heir := r.waitHeir(own, "o"); heir != orch || r.readFile(heir, own) != "the orchestrator's edit\n" {
		t.Fatalf("%s at %s with %q, want the successor %s holding the orchestrator's edit", own, heir, r.readFile(heir, own), orch)
	}
	mine := ownedBy(t, r.waitAgreed(), "p1")
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce("p1", mine, "under the successor\n") == nil
	}, "p1 editing under the successor")
	r.checkLog()
}

// TestIntegrationFailoverUnderLoss kills an owner and then the orchestrator on a lossy network while
// other owners keep editing, then releases a file and patches it through the new orchestrator.
func TestIntegrationFailoverUnderLoss(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	_, roster := r.splitAndWait()
	net.SetDropPercent(10)
	net.SetDuplicatePercent(10)
	net.SetMaxDelay(10 * time.Millisecond)

	// p2 edits its file for the whole test, a takeover may fence it for a moment but nothing else may fail
	busy := ownedBy(t, roster, "p2")
	stop, edited := make(chan struct{}), make(chan struct{})
	edit := r.editor("p2")
	go func() {
		defer close(edited)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if err := edit(busy, fmt.Sprintf("busy %d\n", i)); err != nil && err != errLeaseExpired {
				t.Errorf("p2 edit %d: %v", i, err)
				return
			}
			time.Sleep(5 * time.Millisecond)
		}
	}()

	lost := ownedBy(t, roster, "p3")
	editFile(t, r, "p3", lost, "p3's last word\n")
	waitCheckpointAcked(t, r, "p3")
	r.kill("p3")
	if heir := r.waitHeir(lost, "p3"); r.readFile(heir, lost) != "p3's last word\n" {
		t.Fatalf("%s at heir %s: got %q, want p3's acked checkpoint", lost, heir, r.readFile(heir, lost))
	}

	own := ownedBy(t, roster, "o")
	editFile(t, r, "o", own, "o's last word\n")
	waitFor(t, 3*time.Second, func() bool { return shadowOf(r, "p1", own) == "o's last word\n" }, "standby holding o's edit")
	r.kill("o")
	orch, _ := r.waitOrch(1)
	if heir := r.waitHeir(own, "o"); r.readFile(heir, own) != "o's last word\n" {
		t.Fatalf("%s at heir %s: got %q, want o's mirrored edit", own, heir, r.readFile(heir, own))
	}

	// p4 owns whatever it inherited, or nothing: hand one of the successor's own files around instead
	released := ownedBy(t, r.waitAgreed(), "p2")
	close(stop)
	<-edited
	editFile(t, r, "p2", released, "final from p2\n")
	if err := r.nodes["p2"].Release(released); err != nil && err != errTimeout {
		t.Fatalf("release: %v", err)
	}
	waitFor(t, 5*time.Second, func() bool {
		return r.nodes[orch].Owner(released) == orch && r.nodes["p4"].Owner(released) == orch
	}, released+" with the new orchestrator")
	waitFor(t, 5*time.Second, func() bool {
		err := r.nodes["p4"].RequestShared(released, "final", "patched")
		// a retry after a lost reply finds the text already replaced
		return err == nil || errors.Is(err, errDeclined)
	}, "p4 patching the released file")
	if got := r.readFile(orch, released); strings.Count(got, "patched") != 1 {
		t.Fatalf("%s after the shared patch: got %q, want it patched once", released, got)
	}

	net.SetDropPercent(0)
	net.SetDuplicatePercent(0)
	net.SetMaxDelay(0)
	r.waitAgreed()
	r.checkLog()
}

// TestIntegrationOrchestratorPartition cuts the orchestrator and one owner off from the majority while
// both sides write, then heals: the sides never write one file at once and the old orchestrator yields.
func TestIntegrationOrchestratorPartition(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 4)
	_, roster := r.splitAndWait()
	net.Partition([]string{"o", "p1"}, []string{"p2", "p3", "p4"})
	minority := map[string]string{"o": ownedBy(t, roster, "o"), "p1": ownedBy(t, roster, "p1")}
	var fenced []chan struct{}
	for id, path := range minority {
		fenced = append(fenced, r.editUntilFenced(id, path))
	}

	// the majority elects p2, waits out the quiet period, and writes the minority's files itself
	waitFor(t, 5*time.Second, func() bool { return r.orchestrator() == "p2" }, "p2 leading the majority side")
	for id, path := range minority {
		var heir string
		waitFor(t, 5*time.Second, func() bool {
			heir = r.nodes["p2"].Owner(path)
			return heir != id && r.nodes[heir].Owner(path) == heir
		}, path+" reassigned on the majority side")
		for i := range 3 {
			if err := r.editOnce(heir, path, fmt.Sprintf("majority %d\n", i)); err != nil {
				t.Fatalf("%s editing %s on the majority side: %v", heir, path, err)
			}
		}
	}
	for _, f := range fenced {
		<-f
	}
	net.Heal()

	if orch, _ := r.waitOrch(1); orch != "p2" {
		t.Fatalf("orchestrator after healing: %s, want p2", orch)
	}
	waitFor(t, 5*time.Second, func() bool {
		members := r.nodes["p2"].Members()
		return slices.Contains(members, "o") && slices.Contains(members, "p1")
	}, "the minority side back in the room")
	for path, owner := range r.waitAgreed() {
		if owner == "o" || owner == "p1" {
			t.Fatalf("%s owned by %s, which was dropped and started over", path, owner)
		}
	}
	r.checkLog()
}

// TestIntegrationThreeNodeDemoPath walks the three laptop demo: edits, a release, an owner crash and
// return, an orchestrator crash and return, an isolated peer, and finally a room with no majority.
func TestIntegrationThreeNodeDemoPath(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 2)
	o := r.nodes["o"]
	o.inLoop(func() { o.policy.Shared = []string{"plan.txt"} })
	_, roster := r.splitAndWait()
	if roster["plan.txt"] != "o" {
		t.Fatalf("shared plan.txt owned by %q, want the orchestrator", roster["plan.txt"])
	}

	// edits: an owner's own, then a patch from someone else
	mine, theirs := ownedBy(t, roster, "p1"), ownedBy(t, roster, "p2")
	editFile(t, r, "p2", theirs, "p2 was here\n")
	if err := r.nodes["p1"].RequestEdit(theirs, "p2", "p1 and p2"); err != nil {
		t.Fatalf("p1 patching p2's %s: %v", theirs, err)
	}
	waitCheckpointAcked(t, r, "p2")

	// release: the file moves to the orchestrator
	if err := r.nodes["p1"].Release(mine); err != nil {
		t.Fatalf("release: %v", err)
	}
	if roster = r.waitAgreed(); roster[mine] != "o" {
		t.Fatalf("released %s owned by %q, want the orchestrator", mine, roster[mine])
	}

	// an owner dies and comes back: its file moved with the last edit, and it returns owning nothing
	r.kill("p2")
	if heir := r.waitHeir(theirs, "p2"); r.readFile(heir, theirs) != "p1 and p2 was here\n" {
		t.Fatalf("%s at heir %s: got %q", theirs, heir, r.readFile(heir, theirs))
	}
	r.restart("p2")
	waitFor(t, 3*time.Second, func() bool { return slices.Contains(o.Members(), "p2") }, "p2 back")

	// the orchestrator dies and comes back: p1 leads epoch 1 with every file, o returns as a plain peer
	r.kill("o")
	if orch, epoch := r.waitOrch(1); orch != "p1" || epoch != 1 {
		t.Fatalf("after o died: orchestrator %s at epoch %d, want p1 at epoch 1", orch, epoch)
	}
	r.waitHeir(mine, "o")
	for path, owner := range r.waitAgreed() {
		if owner != "p1" {
			t.Fatalf("%s owned by %q after the takeover, want the successor p1", path, owner)
		}
	}
	r.restart("o")
	waitFor(t, 3*time.Second, func() bool { return slices.Contains(r.nodes["p1"].Members(), "o") }, "o back")
	if r.waitOrch(1); r.isOrchestrator("o") {
		t.Fatalf("o came back as orchestrator")
	}

	// a peer is isolated: it loses its lease and the room drops it
	net.Partition([]string{"o", "p1"}, []string{"p2"})
	waitFor(t, 3*time.Second, func() bool {
		var leased bool
		p2 := r.nodes["p2"]
		p2.inLoop(func() { leased = p2.leased() })
		return !leased && !slices.Contains(r.nodes["p1"].Members(), "p2")
	}, "p2 fenced and dropped")

	// and with o gone too there is no majority: edits stop, reads go on
	r.kill("o")
	waitFor(t, 3*time.Second, func() bool {
		return r.editOnce("p1", mine, "alone\n") == errLeaseExpired
	}, "p1 unable to edit without a majority")
	if _, err := r.nodes["p1"].Read(theirs); err != nil {
		t.Fatalf("p1 reading with no majority: %v", err)
	}
	r.checkLog()
}

// TestIntegrationHandoverThenCrash hands the role over and then crashes the new orchestrator together
// with an owner: two epochs, one orchestrator each, and nothing acked is lost.
func TestIntegrationHandoverThenCrash(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 4)
	_, roster := r.splitAndWait()
	if err := r.nodes["o"].Handover("p3"); err != nil {
		t.Fatalf("handover: %v", err)
	}
	if orch, epoch := r.waitOrch(1); orch != "p3" || epoch != 1 {
		t.Fatalf("after the handover: orchestrator %s at epoch %d, want p3 at epoch 1", orch, epoch)
	}

	path := ownedBy(t, roster, "p2")
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce("p2", path, "acked under p3\n") == nil
	}, "p2 editing under p3")
	waitCheckpointAcked(t, r, "p2")
	r.kill("p3")
	r.kill("p2")

	orch, epoch := r.waitOrch(2)
	if epoch != 2 {
		t.Fatalf("after p3 died: %s leads epoch %d, want 2", orch, epoch)
	}
	if heir := r.waitHeir(path, "p2"); r.readFile(heir, path) != "acked under p3\n" {
		t.Fatalf("%s at heir %s: got %q, want the checkpoint p3 acked", path, heir, r.readFile(heir, path))
	}
	r.checkLog()
}

// TestIntegrationUDPRoom runs a room of three on real UDP sockets: split, reads, edits, an edit request and
// a release, then the orchestrator dies and a successor takes over with nothing acked lost.
func TestIntegrationUDPRoom(t *testing.T) {
	r := newUDPRoom(t, 2)
	o, p1, p2 := r.ids[0], r.ids[1], r.ids[2]
	_, roster := r.splitAndWait()
	theirs, mine := ownedBy(t, roster, p2), ownedBy(t, roster, p1)
	if got, err := r.nodes[p1].Read(theirs); err != nil || string(got) != seedFiles[theirs] {
		t.Fatalf("%s reading %s over UDP: got %q, %v", p1, theirs, got, err)
	}
	editFile(t, r, p2, theirs, "p2 was here\n")
	if err := r.nodes[p1].RequestEdit(theirs, "p2", "p1 and p2"); err != nil {
		t.Fatalf("edit request over UDP: %v", err)
	}
	waitCheckpointAcked(t, r, p2)
	if err := r.nodes[p1].Release(mine); err != nil {
		t.Fatalf("release over UDP: %v", err)
	}

	r.kill(o)
	orch, _ := r.waitOrch(1)
	// ports are random, so either peer may hold the lowest address
	if want := min(p1, p2); orch != want {
		t.Fatalf("successor over UDP: %s, want the lowest address %s", orch, want)
	}
	// the released file was the old orchestrator's, so it comes to the successor from its mirror
	if heir := r.waitHeir(mine, o); heir != orch || r.readFile(orch, mine) != seedFiles[mine] {
		t.Fatalf("%s at %s with %q after the takeover, want the successor %s", mine, heir, r.readFile(heir, mine), orch)
	}
	waitFor(t, 2*time.Second, func() bool {
		return r.editOnce(p2, theirs, "under the successor\n") == nil
	}, p2+" editing under the successor")
	r.checkLog()
}

// TestIntegrationNoticesAcrossTakeover sends notices before and after the orchestrator dies: each lands
// in every live inbox once, along with the successor's word that it took over.
func TestIntegrationNoticesAcrossTakeover(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 3)
	r.splitAndWait()
	net.SetDropPercent(10)
	net.SetDuplicatePercent(10)
	if err := r.nodes["p2"].Broadcast("before"); err != nil && err != errTimeout {
		t.Fatalf("broadcast before: %v", err)
	}
	for _, id := range r.ids {
		r.waitInbox(id, 1)
	}

	r.kill("o")
	orch, epoch := r.waitOrch(1)
	if err := r.nodes["p3"].Broadcast("after"); err != nil && err != errTimeout {
		t.Fatalf("broadcast after: %v", err)
	}
	want := []string{"p3: after", fmt.Sprintf("%s: %s took over as orchestrator at epoch %d", orch, orch, epoch)}
	for id := range r.nodes {
		got := r.waitInbox(id, 2)
		time.Sleep(time.Duration(4*r.params.HeartbeatMillis) * time.Millisecond)
		got = append(got, r.nodes[id].Inbox()...)
		var texts []string
		for _, n := range got {
			// the old orchestrator dropping out shows up once its quiet period ends, maybe not yet
			if n.Text != "o dropped out, its files were reassigned" {
				texts = append(texts, n.From+": "+n.Text)
			}
		}
		slices.Sort(texts)
		slices.Sort(want)
		if !slices.Equal(texts, want) {
			t.Fatalf("%s's inbox after the takeover: got %q, want %q", id, texts, want)
		}
	}
}
