package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/anish-jai/agora/agora"
)

// TestWatchFollowsAgentNodes points the watcher at three fake agent APIs and checks the page's view:
// names for owners, the editing lock, files changing hands and a node that stops answering.
func TestWatchFollowsAgentNodes(t *testing.T) {
	var mu sync.Mutex
	roster := map[string]string{"main.go": "n0", "store.go": "n1", "handlers.go": "n2"}
	snaps := map[string]*agora.Snapshot{
		"n0": {ID: "n0", Orch: "n0", Standby: "n1", IsOrch: true, Leased: true, Version: 1, Roster: roster},
		"n1": {ID: "n1", Orch: "n0", Leased: true, Version: 1, Roster: roster, Editing: []string{"store.go"}},
		"n2": {ID: "n2", Orch: "n0", Leased: true, Version: 1, Roster: roster},
	}
	var spec []string
	servers := make(map[string]*httptest.Server)
	for _, name := range []string{"lead=n0", "storage=n1", "api=n2"} {
		name, id, _ := strings.Cut(name, "=")
		servers[id] = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			mu.Lock()
			defer mu.Unlock()
			st := status{Snapshot: *snaps[id]}
			if id == "n2" {
				st.Actions = append(st.Actions, struct {
					Seq  int
					Text string
				}{1, "patched main.go, owned by n0"})
			}
			json.NewEncoder(w).Encode(st)
		}))
		defer servers[id].Close()
		spec = append(spec, name+"="+servers[id].URL)
	}
	w := newWatcher(strings.Join(spec, ","))
	s := w.state()
	if s.Lead != "lead" || len(s.Agents) != 3 || s.Agents[1].Role != "standby" {
		t.Fatalf("lead %q, agents %+v", s.Lead, s.Agents)
	}
	want := []fileState{{"handlers.go", "api", false, false}, {"main.go", "lead", true, false}, {"store.go", "storage", false, true}}
	if !slices.Equal(s.Files, want) {
		t.Fatalf("files %+v, want %+v", s.Files, want)
	}
	// a renewed lease is a heartbeat getting through, and the orchestrator flashes with it
	mu.Lock()
	snaps["n2"].LeaseLeft = time.Second
	mu.Unlock()
	if s = w.state(); s.Agents[2].Beat < 0 || s.Agents[0].Beat < 0 || s.Agents[1].Beat >= 0 {
		t.Fatalf("heartbeats: %+v", s.Agents)
	}
	// storage finishes its edit, then dies and its file goes back to the lead
	mu.Lock()
	snaps["n1"].Editing = nil
	mu.Unlock()
	w.state()
	servers["n1"].Close()
	mu.Lock()
	moved := map[string]string{"main.go": "n0", "store.go": "n0", "handlers.go": "n2"}
	snaps["n0"].Roster, snaps["n0"].Version = moved, 2
	mu.Unlock()
	s = w.state()
	if s.Agents[1].Status != "down" || s.Files[2].Owner != "lead" {
		t.Fatalf("after storage died: agents %+v files %+v", s.Agents, s.Files)
	}
	log := strings.Join(s.Events, "\n")
	for _, line := range []string{"lead leads the room at epoch 0", "storage is editing store.go", "storage finished store.go",
		"storage stopped answering", "lead now owns store.go", "api patched main.go, owned by lead"} {
		if !strings.Contains(log, line) {
			t.Errorf("event log misses %q:\n%s", line, log)
		}
	}
}
