// Property 2: every node agrees on one roster, and every file lands with its owner.

package agora

import (
	"slices"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// checkJoinAndSplit splits a joined room and checks agreement on the roster, members and file contents.
func checkJoinAndSplit(t *testing.T, r *testRoom) {
	version, roster := r.splitAndWait()
	if version != 1 {
		t.Fatalf("roster version after one split: got %d, want 1", version)
	}
	if len(roster) != len(seedFiles) {
		t.Fatalf("roster has %d files, want %d: %v", len(roster), len(seedFiles), roster)
	}
	want := slices.Sorted(slices.Values(r.ids))
	for _, id := range r.ids {
		if got := slices.Sorted(slices.Values(r.nodes[id].Members())); !slices.Equal(got, want) {
			t.Fatalf("%s members: got %v, want %v", id, got, want)
		}
	}
	for path, owner := range roster {
		if !slices.Contains(r.ids, owner) {
			t.Fatalf("%s owned by unknown node %q", path, owner)
		}
		if got := r.readFile(owner, path); got != seedFiles[path] {
			t.Fatalf("%s in owner %s's dir: got %q, want %q", path, owner, got, seedFiles[path])
		}
	}
}

// TestJoinClean checks join and split on a perfect network.
func TestJoinClean(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 3)
	checkJoinAndSplit(t, r)
}

// TestJoinLossy checks that drops, duplicates and reordering only slow agreement down.
func TestJoinLossy(t *testing.T) {
	net := agoranet.NewNetwork()
	net.SetDropPercent(20)
	net.SetDuplicatePercent(10)
	net.SetMaxDelay(10 * time.Millisecond)
	r := newTestRoom(t, net, 4)
	checkJoinAndSplit(t, r)
}

// TestCohortFixedAtFirstSplit checks every node holds the split-time members as the cohort, even after one dies.
func TestCohortFixedAtFirstSplit(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	r.splitAndWait()
	want := []string{"o", "p1", "p2"}
	check := func() {
		t.Helper()
		for id, n := range r.nodes {
			var got []string
			n.inLoop(func() { got = n.cohort })
			if !slices.Equal(got, want) {
				t.Fatalf("%s cohort: got %v, want %v", id, got, want)
			}
		}
	}
	check()
	killAndReap(t, r, "p2")
	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	check()
}
