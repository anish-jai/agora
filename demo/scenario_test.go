// The live demo script, driven through the page's own handlers on fast timers, so the demo can't break
// in front of the class.

package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anish-jai/agora/agora"
)

// browser drives a running room through the HTTP handlers the page uses.
type browser struct {
	t *testing.T
	h http.Handler
}

// state fetches what the page would draw.
func (p browser) state() state {
	p.t.Helper()
	w := httptest.NewRecorder()
	p.h.ServeHTTP(w, httptest.NewRequest("GET", "/api/state", nil))
	var s state
	if err := json.NewDecoder(w.Body).Decode(&s); err != nil {
		p.t.Fatalf("decoding state: %v", err)
	}
	return s
}

// press clicks a button and returns the event line and any text it shows.
func (p browser) press(action, as, path, text string) (string, string) {
	p.t.Helper()
	body, _ := json.Marshal(request{action, as, path, text})
	w := httptest.NewRecorder()
	p.h.ServeHTTP(w, httptest.NewRequest("POST", "/api/do", bytes.NewReader(body)))
	var out map[string]string
	if err := json.NewDecoder(w.Body).Decode(&out); err != nil {
		p.t.Fatalf("decoding the reply to %s: %v", action, err)
	}
	return out["Msg"], out["Text"]
}

// wait polls the page until cond holds of what it draws.
func (p browser) wait(what string, cond func(state) bool) state {
	p.t.Helper()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		if s := p.state(); cond(s) {
			return s
		} else if time.Now().After(deadline) {
			p.t.Fatalf("timed out waiting for %s, page shows %+v", what, s)
		}
	}
}

// node finds one node's card.
func (s state) node(id string) nodeState {
	for _, n := range s.Nodes {
		if n.ID == id {
			return n
		}
	}
	return nodeState{}
}

// owns lists the files id owns.
func (s state) owns(id string) []string {
	var paths []string
	for _, f := range s.Files {
		if f.Owner == id {
			paths = append(paths, f.Path)
		}
	}
	return paths
}

// TestIntegrationDemoScript walks the presentation's script from start to finish.
func TestIntegrationDemoScript(t *testing.T) {
	r, err := newRoom(&agora.Params{HeartbeatMillis: 50, DeadMillis: 400, ReassignMillis: 200, LeaseMillis: 500, RequestMillis: 400})
	if err != nil {
		t.Fatalf("starting the room: %v", err)
	}
	defer r.close()
	p := browser{t, r.handler()}

	// 1. the split: three owners, go.mod shared on the orchestrator
	s := p.wait("the split to reach every node", func(s state) bool { return len(s.Files) == len(demoFiles) && len(s.owns("p2")) > 0 })
	if s.Lead != "o" || len(s.owns("o")) == 0 {
		t.Fatalf("after the split: lead %q, o owns %v", s.Lead, s.owns("o"))
	}
	for _, f := range s.Files {
		if f.Path == "go.mod" && (f.Owner != "o" || !f.Shared) {
			t.Fatalf("go.mod owned by %s, shared %v, want the orchestrator's shared file", f.Owner, f.Shared)
		}
	}

	// 2. edits: the owner's own, then a request from someone else, then a shared patch
	file := s.owns("p2")[0]
	if msg, _ := p.press("edit", "p2", file, ""); msg != "p2 edited "+file {
		t.Fatalf("owner edit: %q", msg)
	}
	if msg, _ := p.press("edit", "p1", file, ""); msg != "p1 asked p2 to edit "+file {
		t.Fatalf("edit request: %q", msg)
	}
	if msg, _ := p.press("edit", "p1", "go.mod", ""); msg != "p1 patched the shared go.mod" {
		t.Fatalf("shared patch: %q", msg)
	}
	if _, text := p.press("read", "o", file, ""); strings.Count(text, "edited by") != 2 {
		t.Fatalf("%s read by o: %q, want both edits", file, text)
	}

	// 3. release: the file goes to the orchestrator
	released := s.owns("p1")[0]
	p.press("release", "p1", released, "")
	p.wait(released+" with the orchestrator", func(s state) bool {
		return !slices.Contains(s.owns("p1"), released) && slices.Contains(s.owns("o"), released)
	})

	// 4. a notice reaches every inbox
	p.press("notice", "p1", "", "merge freeze at 5pm")
	p.wait("the notice in every inbox", func(s state) bool {
		return s.node("o").Inbox >= 1 && s.node("p1").Inbox >= 1 && s.node("p2").Inbox >= 1
	})
	if _, text := p.press("inbox", "p2", "", ""); !strings.Contains(text, "p1: merge freeze at 5pm") {
		t.Fatalf("p2's inbox: %q", text)
	}

	// 5. and 6. an owner dies, its files move with its last edit, and it comes back owning nothing
	p.press("kill", "p2", "", "")
	s = p.wait("p2's files moved", func(s state) bool { return s.node("p2").Status == "dead" && len(s.owns("p2")) == 0 })
	if _, text := p.press("read", "p1", file, ""); strings.Count(text, "edited by") != 2 {
		t.Fatalf("%s after p2 died: %q, want the last checkpoint with both edits", file, text)
	}
	p.press("restart", "p2", "", "")
	p.wait("p2 back", func(s state) bool { return s.node("p2").Status == "ok" })

	// 7. and 8. the orchestrator dies, p1 takes over with its files, and it comes back as a peer
	p.press("kill", "o", "", "")
	p.wait("p1 leading epoch 1 with o's files", func(s state) bool {
		return s.Lead == "p1" && s.Epoch == 1 && len(s.owns("o")) == 0 && slices.Contains(s.owns("p1"), "go.mod")
	})
	p.press("restart", "o", "", "")
	s = p.wait("o back", func(s state) bool { return s.node("o").Status == "ok" })
	if s.node("o").Role == "orchestrator" {
		t.Fatalf("o came back as orchestrator")
	}

	// splitting again spreads the files back out
	p.press("split", "p1", "", "")
	p.wait("files spread out again", func(s state) bool { return len(s.owns("o")) > 0 && len(s.owns("p2")) > 0 })

	// 9. an isolated node loses its lease
	p.press("isolate", "p2", "", "")
	p.wait("p2 cut off without a lease", func(s state) bool { return s.node("p2").Status == "isolated" && s.node("p2").Lease == 0 })

	// 10. with o gone too there is no majority: no orchestrator, and p1 can't write
	p.press("kill", "o", "", "")
	p.wait("no orchestrator", func(s state) bool { return s.Lead == "" && s.node("p1").Status == "fenced" })
	if msg, _ := p.press("edit", "p1", p.state().owns("p1")[0], ""); !strings.Contains(msg, "lease expired") {
		t.Fatalf("p1 editing with no majority: %q, want it refused", msg)
	}
}
