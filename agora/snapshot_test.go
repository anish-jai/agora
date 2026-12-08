// Snapshots: every node's view agrees once a takeover settles.

package agora

import (
	"slices"
	"testing"

	"github.com/anish-jai/agora/agoranet"
)

// TestSnapshotAgreesAfterFailover kills the orchestrator and checks every survivor's snapshot tells the same story.
func TestSnapshotAgreesAfterFailover(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	r.kill("o")
	orch, epoch := r.waitOrch(1)
	roster = r.waitAgreed()

	p2 := r.nodes["p2"]
	if err := p2.BeginEdit(path); err != nil {
		t.Fatalf("begin edit: %v", err)
	}
	defer p2.EndEdit(path)
	for id, n := range r.nodes {
		s := n.Snapshot()
		if s.ID != id || s.Orch != orch || s.Epoch != epoch || s.IsOrch != (id == orch) {
			t.Fatalf("%s snapshot: id %s, orchestrator %s at epoch %d, want %s at epoch %d", id, s.ID, s.Orch, s.Epoch, orch, epoch)
		}
		if wantSB := map[bool]string{true: "p2"}[id == orch]; s.Standby != wantSB {
			t.Fatalf("%s snapshot: standby %q, want %q", id, s.Standby, wantSB)
		}
		if len(s.Roster) != len(roster) || !slices.Equal(s.Cohort, []string{"o", "p1", "p2"}) {
			t.Fatalf("%s snapshot: %d files, cohort %v", id, len(s.Roster), s.Cohort)
		}
		if !s.Leased || !s.IsOrch && s.LeaseLeft <= 0 {
			t.Fatalf("%s snapshot: leased %v with %v left, want a live lease", id, s.Leased, s.LeaseLeft)
		}
	}
	if s := p2.Snapshot(); !slices.Equal(s.Editing, []string{path}) {
		t.Fatalf("p2 editing %v, want [%s]", s.Editing, path)
	}
	if s := r.nodes["p1"].Snapshot(); len(s.Editing) != 0 {
		t.Fatalf("p1 editing %v, want nothing", s.Editing)
	}

	// a closed node reports nothing
	r.kill("p2")
	if s := p2.Snapshot(); s.ID != "" {
		t.Fatalf("closed p2 snapshot: %+v, want the zero Snapshot", s)
	}
}
