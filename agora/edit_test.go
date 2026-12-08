// Property 4: a cross-owner edit is applied exactly once, however often it is resent or duplicated.

package agora

import (
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// TestEditExactlyOnceLossy has three peers send distinct edits to one owner through drops, duplicates and delay.
func TestEditExactlyOnceLossy(t *testing.T) {
	net := agoranet.NewNetwork()
	r := newTestRoom(t, net, 3)
	_, roster := r.splitAndWait()
	// the orchestrator is never fenced, so a lost lease can't decline an edit here
	path := ownedBy(t, roster, "o")
	const each = 4
	requesters := []string{"p1", "p2", "p3"}
	var slots []string
	for _, id := range requesters {
		for i := range each {
			slots = append(slots, fmt.Sprintf("[%s-%d]", id, i))
		}
	}
	if err := r.editOnce("o", path, strings.Join(slots, "\n")+"\n"); err != nil {
		t.Fatalf("seeding slots: %v", err)
	}
	net.SetDropPercent(20)
	net.SetDuplicatePercent(30)
	net.SetMaxDelay(10 * time.Millisecond)

	var wg sync.WaitGroup
	for _, id := range requesters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range each {
				old := fmt.Sprintf("[%s-%d]", id, i)
				if err := r.nodes[id].RequestEdit(path, old, old+" done"); err != nil {
					t.Errorf("%s edit %s: %v", id, old, err)
				}
			}
		}()
	}
	wg.Wait()

	final := r.readFile("o", path)
	for _, slot := range slots {
		if got := strings.Count(final, slot+" done"); got != 1 {
			t.Fatalf("%s applied %d times, want once, file:\n%s", slot, got, final)
		}
	}
	if err := r.wlog.CheckExactlyOnce(); err != nil {
		t.Fatalf("exactly once: %v", err)
	}
	if err := r.wlog.CheckSingleWriter(); err != nil {
		t.Fatalf("single writer: %v", err)
	}
}

// TestEditDeclinedAndTimeout checks a missing old text is declined, a local edit applies, and a dead owner times out.
func TestEditDeclinedAndTimeout(t *testing.T) {
	r := newTestRoom(t, agoranet.NewNetwork(), 2)
	_, roster := r.splitAndWait()
	path := ownedBy(t, roster, "p2")
	seed := seedFiles[path]

	if err := r.nodes["p1"].RequestEdit(path, "not in the file", "x"); !errors.Is(err, errDeclined) {
		t.Fatalf("edit with missing old text: got %v, want errDeclined", err)
	}
	if err := r.nodes["p2"].RequestEdit(path, seed, "local\n"); err != nil {
		t.Fatalf("owner's own edit: %v", err)
	}
	if got := r.readFile("p2", path); got != "local\n" {
		t.Fatalf("after local edit: got %q, want \"local\\n\"", got)
	}

	// with the orchestrator down too nothing is reassigned, so p1 keeps sending to the dead owner
	r.net.Kill("o")
	r.net.Kill("p2")
	if err := r.nodes["p1"].RequestEdit(path, "local", "remote"); err != errTimeout {
		t.Fatalf("edit to a dead owner: got %v, want errTimeout", err)
	}
}
