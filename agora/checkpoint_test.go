// Property 6: a new owner starts from the dead owner's last acked checkpoint.

package agora

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// editFile rewrites path on id's disk inside an edit window, the way an app would.
func editFile(t *testing.T, r *testRoom, id, path, data string) {
	t.Helper()
	n := r.nodes[id]
	if err := n.BeginEdit(path); err != nil {
		t.Fatalf("%s BeginEdit %s: %v", id, path, err)
	}
	if err := os.WriteFile(filepath.Join(r.dirs[id], filepath.FromSlash(path)), []byte(data), 0644); err != nil {
		t.Fatalf("%s writing %s: %v", id, path, err)
	}
	if err := n.EndEdit(path); err != nil {
		t.Fatalf("%s EndEdit %s: %v", id, path, err)
	}
}

// waitCheckpointAcked waits until id has no checkpoint left waiting on an ack.
func waitCheckpointAcked(t *testing.T, r *testRoom, id string) {
	t.Helper()
	n := r.nodes[id]
	waitFor(t, 2*time.Second, func() bool {
		pending := true
		n.inLoop(func() { pending = n.cp.unacked != nil })
		return !pending
	}, id+"'s checkpoint acked")
}

// checkRecovered kills owner and checks its file moves to a live member with the edited contents.
func checkRecovered(t *testing.T, r *testRoom, owner, path, want string) {
	t.Helper()
	killAndReap(t, r, owner)
	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	heir := roster[path]
	if heir == owner || heir == "" {
		t.Fatalf("%s owned by %q after %s died, want a live member", path, heir, owner)
	}
	if got := r.readFile(heir, path); got != want {
		t.Fatalf("%s at new owner %s: got %q, want the last checkpoint %q", path, heir, got, want)
	}
}

// TestCheckpointSurvivesOwnerCrash edits a file twice, kills the owner and checks the heir has the second edit.
func TestCheckpointSurvivesOwnerCrash(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	editFile(t, r, "p2", path, "first edit\n")
	editFile(t, r, "p2", path, "second edit\n")
	waitCheckpointAcked(t, r, "p2")

	o := r.nodes["o"]
	var logged bool
	o.inLoop(func() {
		logged = slices.ContainsFunc(o.cp.log, func(e logEntry) bool {
			return e.Owner == "p2" && slices.Contains(e.Paths, path)
		})
	})
	if !logged {
		t.Fatalf("orchestrator log has no checkpoint of %s from p2", path)
	}
	checkRecovered(t, r, "p2", path, "second edit\n")
}

// TestCheckpointLossy does the same with drops, duplicates and reordering, so the resend and dedup paths run.
func TestCheckpointLossy(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	r.net.SetDropPercent(20)
	r.net.SetDuplicatePercent(20)
	r.net.SetMaxDelay(10 * time.Millisecond)
	path := ownedBy(t, roster, "p2")
	editFile(t, r, "p2", path, "edited under loss\n")
	waitCheckpointAcked(t, r, "p2")
	checkRecovered(t, r, "p2", path, "edited under loss\n")
}

// shadowOf reads id's shadow copy of path on its own loop.
func shadowOf(r *testRoom, id, path string) string {
	var data string
	n := r.nodes[id]
	n.inLoop(func() { data = string(n.cp.shadow[path]) })
	return data
}

// TestCheckpointMirroredBeforeAck cuts the standby off and checks an owner's checkpoint waits for it.
func TestCheckpointMirroredBeforeAck(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	// the checkpoint p2 shipped on getting its files has to settle first
	waitCheckpointAcked(t, r, "p2")

	r.net.Partition([]string{"o", "p2"}, []string{"p1"})
	editFile(t, r, "p2", path, "mirrored\n")
	// a few heartbeats, well short of giving up on p1 and picking another standby
	time.Sleep(time.Duration(3*r.params.HeartbeatMillis) * time.Millisecond)
	var pending bool
	p2 := r.nodes["p2"]
	p2.inLoop(func() { pending = p2.cp.unacked != nil })
	if !pending {
		t.Fatalf("p2's checkpoint was acked while the standby p1 was cut off")
	}

	r.net.Heal()
	waitCheckpointAcked(t, r, "p2")
	if got := shadowOf(r, "p1", path); got != "mirrored\n" {
		t.Fatalf("standby's copy of %s after the ack: got %q, want %q", path, got, "mirrored\n")
	}
}

// TestOrchestratorFilesMirrored checks the orchestrator's own edits reach the standby.
func TestOrchestratorFilesMirrored(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "o")
	editFile(t, r, "o", path, "from the orchestrator\n")
	waitFor(t, 2*time.Second, func() bool {
		return shadowOf(r, "p1", path) == "from the orchestrator\n"
	}, "standby holding the orchestrator's edit")
}

// TestStandbyReplacedGetsFullCopy kills the standby and checks the next one ends up with every shadow copy.
func TestStandbyReplacedGetsFullCopy(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 3)
	_, roster := r.splitAndWait()
	for path, owner := range roster {
		editFile(t, r, owner, path, "v2 "+path+"\n")
	}
	for _, id := range []string{"p1", "p2", "p3"} {
		waitCheckpointAcked(t, r, id)
	}
	killAndReap(t, r, "p1")
	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)

	// p2 is the standby now, its own files are on its disk and the rest must be mirrored
	waitFor(t, 2*time.Second, func() bool {
		for path, owner := range roster {
			if owner != "p2" && shadowOf(r, "p2", path) != "v2 "+path+"\n" {
				return false
			}
		}
		return true
	}, "new standby p2 holding every other owner's files")
}
