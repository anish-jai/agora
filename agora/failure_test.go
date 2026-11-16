// Property 3: a dead peer is dropped and its files go to live members in time; it can come back cold.

package agora

import (
	"maps"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/cmu440/agoranet"
)

// killAndReap crashes id, takes it out of the room and waits until the orchestrator drops it.
func killAndReap(t *testing.T, r *testRoom, id string) {
	t.Helper()
	dead := r.nodes[id]
	delete(r.nodes, id)
	r.net.Kill(id)
	dead.Close()
	p := r.params
	// reaping runs on the orchestrator's tick, so allow a couple of heartbeats of slack
	limit := time.Duration(p.DeadMillis+p.ReassignMillis+2*p.HeartbeatMillis) * time.Millisecond
	start := time.Now()
	waitFor(t, 2*time.Second, func() bool {
		return !slices.Contains(r.nodes["o"].Members(), id)
	}, id+" dropped from members")
	if took := time.Since(start); took > limit {
		t.Fatalf("%s reaped after %v, want within %v", id, took, limit)
	}
}

// TestDeadPeerReassigned kills a peer that owns files and checks they all move to live members.
func TestDeadPeerReassigned(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, before := r.splitAndWait()
	if !slices.Contains(slices.Collect(maps.Values(before)), "p2") {
		t.Fatalf("p2 owns nothing after split, test needs it to: %v", before)
	}
	killAndReap(t, r, "p2")

	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	if len(roster) != len(seedFiles) {
		t.Fatalf("roster has %d files after reassignment, want %d: %v", len(roster), len(seedFiles), roster)
	}
	for path, owner := range roster {
		if owner != "o" && owner != "p1" {
			t.Fatalf("%s owned by %q after p2 died, want a live member", path, owner)
		}
		if got := r.readFile(owner, path); got != seedFiles[path] {
			t.Fatalf("%s at new owner %s: got %q, want %q", path, owner, got, seedFiles[path])
		}
	}
	if got := r.nodes["p1"].Members(); slices.Contains(got, "p2") {
		t.Fatalf("p1 still lists p2 as a member: %v", got)
	}
}

// TestColdRestartRejoins brings a reaped peer back with a fresh node and checks it rejoins owning nothing.
func TestColdRestartRejoins(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	r.splitAndWait()
	killAndReap(t, r, "p2")

	r.net.Revive("p2")
	dir := t.TempDir()
	r.dirs["p2"] = dir
	r.nodes["p2"] = NewNode("p2", r.net.Endpoint("p2"), dir, false, r.params, DefaultPolicy(), r.wlog)
	waitFor(t, 2*time.Second, func() bool {
		return slices.Contains(r.nodes["o"].Members(), "p2")
	}, "p2 rejoined")

	version, roster := r.nodes["o"].Roster()
	r.waitRoster(version, roster)
	for path, owner := range roster {
		if owner == "p2" {
			t.Fatalf("restarted p2 owns %s, want nothing", path)
		}
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 0 {
		t.Fatalf("restarted p2 got %d files in its dir, want none", len(entries))
	}
}
