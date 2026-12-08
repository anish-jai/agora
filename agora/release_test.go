// Handing files back: Release, Done, shared files and RequestShared.

package agora

import (
	"errors"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// TestReleaseHandsFileBack releases an edited file and checks the orchestrator owns its final contents.
func TestReleaseHandsFileBack(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	const want = "final\n"
	editFile(t, r, "p2", path, want)
	if err := r.nodes["p2"].Release(path); err != nil {
		t.Fatalf("release: %v", err)
	}
	// the ack means a second copy exists, here on the standby p1
	if got := shadowOf(r, "p1", path); got != want {
		t.Fatalf("standby's copy of %s after the release was acked: got %q, want %q", path, got, want)
	}

	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	if roster[path] != "o" {
		t.Fatalf("%s owned by %q after its release, want the orchestrator", path, roster[path])
	}
	if got := r.readFile("o", path); got != want {
		t.Fatalf("%s at the orchestrator: got %q, want %q", path, got, want)
	}
	if err := r.nodes["p2"].BeginEdit(path); err != errNotOwner {
		t.Fatalf("p2 begin edit after releasing: got %v, want errNotOwner", err)
	}
	if err := r.editOnce("o", path, "the orchestrator's now\n"); err != nil {
		t.Fatalf("orchestrator editing the released file: %v", err)
	}
}

// TestReleaseWhileEditingRefused checks a file can't be released mid-edit or by someone who doesn't own it.
func TestReleaseWhileEditingRefused(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	p2 := r.nodes["p2"]
	if err := p2.BeginEdit(path); err != nil {
		t.Fatalf("begin edit: %v", err)
	}
	if err := p2.Release(path); err != errEditing {
		t.Fatalf("release mid-edit: got %v, want errEditing", err)
	}
	if err := p2.EndEdit(path); err != nil {
		t.Fatalf("end edit: %v", err)
	}
	if err := r.nodes["p1"].Release(path); err != errNotOwner {
		t.Fatalf("p1 releasing p2's file: got %v, want errNotOwner", err)
	}
	if err := p2.Release(path); err != nil {
		t.Fatalf("release after the edit: %v", err)
	}
}

// TestDoneReleasesEverything checks Done leaves a peer owning nothing, with every file intact at the orchestrator.
func TestDoneReleasesEverything(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 1)
	_, before := r.splitAndWait()
	if err := r.nodes["p1"].Done(); err != nil {
		t.Fatalf("done: %v", err)
	}
	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	for path := range before {
		if roster[path] != "o" {
			t.Fatalf("%s owned by %q after p1 was done, want the orchestrator", path, roster[path])
		}
		if got := r.readFile("o", path); got != seedFiles[path] {
			t.Fatalf("%s at the orchestrator: got %q, want %q", path, got, seedFiles[path])
		}
	}
}

// TestReleaseLossyExactlyOnce releases over a lossy, duplicating network and checks it lands once.
func TestReleaseLossyExactlyOnce(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 2)
	before, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	net.SetDropPercent(20)
	net.SetDuplicatePercent(20)
	net.SetMaxDelay(10 * time.Millisecond)

	// a timeout only means the ack is late, the release itself keeps going
	if err := r.nodes["p2"].Release(path); err != nil && err != errTimeout {
		t.Fatalf("release: %v", err)
	}
	waitFor(t, 3*time.Second, func() bool {
		return r.nodes["o"].Owner(path) == "o" && r.nodes["p2"].Owner(path) == "o"
	}, path+" with the orchestrator")
	net.SetDropPercent(0)
	net.SetDuplicatePercent(0)
	// resent and duplicated releases keep arriving for a while and must change nothing
	time.Sleep(time.Duration(4*r.params.HeartbeatMillis) * time.Millisecond)
	if v, _ := r.nodes["o"].Roster(); v != before+1 {
		t.Fatalf("roster version %d after one release from version %d, want exactly one bump", v, before)
	}
	if err := r.editOnce("o", path, "after the release\n"); err != nil {
		t.Fatalf("orchestrator editing the released file: %v", err)
	}
	if err := r.wlog.CheckSingleWriter(); err != nil {
		t.Fatalf("single writer: %v", err)
	}
}

// TestRequestSharedPatch patches one of the orchestrator's files and is refused on a peer's.
func TestRequestSharedPatch(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	shared, private := ownedBy(t, roster, "o"), ownedBy(t, roster, "p2")
	old := seedFiles[shared]
	if err := r.nodes["p1"].RequestShared(shared, old, "patched by p1\n"); err != nil {
		t.Fatalf("patching the orchestrator's %s: %v", shared, err)
	}
	if got := r.readFile("o", shared); got != "patched by p1\n" {
		t.Fatalf("%s after the shared patch: got %q", shared, got)
	}
	if err := r.nodes["p1"].RequestShared(private, seedFiles[private], "nope\n"); !errors.Is(err, errNotShared) {
		t.Fatalf("shared patch on p2's %s: got %v, want errNotShared", private, err)
	}
	if got := r.readFile("p2", private); got != seedFiles[private] {
		t.Fatalf("%s changed by a refused shared patch: got %q", private, got)
	}
}

// TestSplitKeepsSharedOnOrchestrator checks files listed as shared stay with the orchestrator at the split.
func TestSplitKeepsSharedOnOrchestrator(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	o := r.nodes["o"]
	o.inLoop(func() { o.policy.Shared = []string{"main.go", "plan.txt"} })
	_, roster := r.splitAndWait()
	for _, path := range []string{"main.go", "plan.txt"} {
		if roster[path] != "o" {
			t.Fatalf("shared %s owned by %q, want the orchestrator", path, roster[path])
		}
	}
	if len(roster) != len(seedFiles) {
		t.Fatalf("roster has %d files, want all %d: %v", len(roster), len(seedFiles), roster)
	}
}
