// Watch mode: one page for a room of coding agents. Instead of running nodes it polls each agent node's
// API for its status, so a single screen shows who owns and edits what across laptops. It only watches,
// the agents drive the room.

package main

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anish-jai/agora/agora"
)

//go:embed watch.html
var watchPage []byte

// agent is one watched node: the name the page shows, its API and what the last poll saw.
type agent struct {
	name, url, id string
	up            bool
	snap          agora.Snapshot // zero while it isn't answering
	heard         time.Time      // its last answer
	full          time.Duration  // the longest lease seen, the lease bar's 100%
	seen          int            // the last of its actions logged
	beat          time.Time      // when its lease was last seen renewed, a heartbeat got through
}

// status is what an agent node's /status returns: its snapshot and the agent's last few actions.
type status struct {
	agora.Snapshot
	Actions []struct {
		Seq  int
		Text string
	}
}

// watcher polls the agents' nodes and keeps the event log.
type watcher struct {
	mu     sync.Mutex
	client *http.Client
	agents []*agent
	lead   agora.Snapshot
	roster map[string]string // as the last orchestrator published it
	events []string
}

// watchState is everything the agents page draws.
type watchState struct {
	Lead           string // "" while no orchestrator answers
	Epoch, Version int
	Agents         []agentState
	Files          []fileState
	Events         []string
}

// agentState is one agent's card.
type agentState struct {
	Name, ID, Role, Status string
	Lease, Silent          float64 // share of a full lease left, and seconds since it last answered
	Beat                   float64 // seconds since its last heartbeat got through, -1 before the first
	Inbox                  int
	Editing                []string
}

// newWatcher parses "lead=http://10.0.0.2:7070,store=http://10.0.0.2:7071", a bare URL naming itself.
func newWatcher(spec string) *watcher {
	w := &watcher{client: &http.Client{Timeout: 400 * time.Millisecond}}
	for _, part := range strings.Split(spec, ",") {
		name, url, ok := strings.Cut(strings.TrimSpace(part), "=")
		if !ok {
			url, name = name, strings.TrimPrefix(name, "http://")
		}
		w.agents = append(w.agents, &agent{name: name, url: strings.TrimRight(url, "/")})
	}
	return w
}

// status fetches one node's status from its API, false if it didn't answer in time.
func (w *watcher) status(url string) (status, bool) {
	var s status
	resp, err := w.client.Get(url + "/status")
	if err != nil {
		return s, false
	}
	defer resp.Body.Close()
	return s, resp.StatusCode == http.StatusOK && json.NewDecoder(resp.Body).Decode(&s) == nil
}

// log adds a timestamped line to the event log, the caller holds w.mu.
func (w *watcher) log(format string, args ...any) {
	w.events = append(w.events, time.Now().Format("15:04:05  ")+fmt.Sprintf(format, args...))
	if len(w.events) > 100 {
		w.events = w.events[1:]
	}
}

// named swaps every node address in text for its agent's name.
func (w *watcher) named(text string) string {
	for _, a := range w.agents {
		if a.id != "" {
			text = strings.ReplaceAll(text, a.id, a.name)
		}
	}
	return text
}

// name returns the agent running node id, or the id itself for a node we don't watch.
func (w *watcher) name(id string) string {
	for _, a := range w.agents {
		if a.id == id {
			return a.name
		}
	}
	return id
}

// state polls every node at once, logs what changed since the last poll and builds the page's view.
func (w *watcher) state() watchState {
	w.mu.Lock()
	defer w.mu.Unlock()
	stats, ups := make([]status, len(w.agents)), make([]bool, len(w.agents))
	var wg sync.WaitGroup
	for i, a := range w.agents {
		wg.Go(func() { stats[i], ups[i] = w.status(a.url) })
	}
	wg.Wait()
	live := make(map[string]agora.Snapshot)
	var noticed []string
	for i, a := range w.agents {
		s, was := stats[i].Snapshot, a.snap
		switch {
		case ups[i] && !a.up && a.id == "":
			w.log("%s is up", a.name)
		case ups[i] && !a.up:
			// a restarted node numbers its actions from 1 again
			w.log("%s is back", a.name)
			a.seen = 0
		case !ups[i] && a.up:
			w.log("%s stopped answering", a.name)
		}
		if a.up, a.snap = ups[i], s; !a.up {
			a.snap = agora.Snapshot{}
			continue
		}
		a.id, a.heard, a.full = s.ID, time.Now(), max(a.full, s.LeaseLeft)
		// a lease only grows when the orchestrator renews it, answering this node's heartbeat
		if s.LeaseLeft > was.LeaseLeft && was.ID != "" {
			a.beat = time.Now()
		}
		live[s.ID] = s
		for _, path := range s.Editing {
			if !slices.Contains(was.Editing, path) {
				w.log("%s is editing %s", a.name, path)
			}
		}
		for _, path := range was.Editing {
			if !slices.Contains(s.Editing, path) {
				w.log("%s finished %s", a.name, path)
			}
		}
		if was.Leased && !s.Leased {
			w.log("%s lost its lease and stops writing", a.name)
		}
		if s.Inbox > was.Inbox {
			noticed = append(noticed, a.name)
		}
		for _, act := range stats[i].Actions {
			if act.Seq > a.seen {
				w.log("%s %s", a.name, w.named(act.Text))
				a.seen = act.Seq
			}
		}
	}
	if len(noticed) > 0 {
		w.log("a notice reached %s", strings.Join(noticed, ", "))
	}
	lead := leadOf(live)
	// the orchestrator's own heartbeats show as the renewals it hands out
	for _, a := range w.agents {
		if a.up && a.snap.IsOrch {
			for _, b := range w.agents {
				if b.beat.After(a.beat) {
					a.beat = b.beat
				}
			}
		}
	}
	switch {
	case lead.IsOrch && (!w.lead.IsOrch || lead.ID != w.lead.ID || lead.Epoch != w.lead.Epoch):
		w.log("%s leads the room at epoch %d", w.name(lead.ID), lead.Epoch)
	case !lead.IsOrch && w.lead.IsOrch:
		w.log("no orchestrator: edits pause until one wins a majority")
	}
	if lead.IsOrch {
		// one line per new owner, so a split or a failover reads as who got what
		gained := make(map[string][]string)
		for _, path := range slices.Sorted(maps.Keys(lead.Roster)) {
			if owner := lead.Roster[path]; w.roster[path] != owner {
				gained[owner] = append(gained[owner], path)
			}
		}
		for _, owner := range slices.Sorted(maps.Keys(gained)) {
			w.log("%s now owns %s", w.name(owner), strings.Join(gained[owner], ", "))
		}
		w.roster = lead.Roster
	}
	w.lead = lead
	st := watchState{Epoch: lead.Epoch, Version: lead.Version, Events: slices.Clone(w.events)}
	if lead.IsOrch {
		st.Lead = w.name(lead.ID)
	}
	for _, a := range w.agents {
		as := agentState{Name: a.name, ID: a.id, Role: "peer", Status: "ok", Inbox: a.snap.Inbox, Editing: a.snap.Editing, Beat: -1}
		if a.up && !a.beat.IsZero() {
			as.Beat = time.Since(a.beat).Seconds()
		}
		switch {
		case !a.up:
			as.Role, as.Status = "", "down"
			if !a.heard.IsZero() {
				as.Silent = time.Since(a.heard).Seconds()
			}
		case a.snap.IsOrch:
			as.Role = "orchestrator"
		case lead.IsOrch && lead.Standby == a.id:
			as.Role = "standby"
		}
		switch {
		case a.up && !a.snap.Leased:
			as.Status = "no lease"
		case a.snap.IsOrch:
			as.Lease = 1
		case a.full > 0:
			// renewals keep a healthy lease above 60%, so the bar only drains once they stop
			as.Lease = min(1, float64(a.snap.LeaseLeft)/float64(a.full)/0.6)
		}
		st.Agents = append(st.Agents, as)
	}
	for _, path := range slices.Sorted(maps.Keys(w.roster)) {
		owner := w.roster[path]
		st.Files = append(st.Files, fileState{
			Path: path, Owner: w.name(owner),
			Shared:  lead.IsOrch && owner == lead.ID,
			Editing: slices.Contains(live[owner].Editing, path),
		})
	}
	return st
}

// handler serves the agents page and its state.
func (w *watcher) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(rw http.ResponseWriter, _ *http.Request) {
		rw.Header().Set("Content-Type", "text/html; charset=utf-8")
		rw.Write(watchPage)
	})
	mux.HandleFunc("GET /api/watch", func(rw http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(rw).Encode(w.state())
	})
	return mux
}
