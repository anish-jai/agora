// A 3-node Agora room with a one-page dashboard: who owns which file right now, and buttons that
// edit, read, release and split files, send notices, and kill, restart and isolate nodes, so failover can
// be watched live. With -udp it runs one real node per laptop instead, and the page shows that laptop's view.
// With -watch it runs no node at all and shows a room of agent nodes through their APIs, see watch.go.

package main

import (
	_ "embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agoranet"
	"github.com/anish-jai/agora/agoraudp"
)

//go:embed index.html
var page []byte

// demoFiles is the small project the room splits, go.mod stays with the orchestrator as a shared file.
var demoFiles = map[string]string{
	"go.mod":      "module shop\n",
	"main.go":     "package main\n",
	"handlers.go": "package main\n\n// http handlers\n",
	"db.go":       "package main\n\n// storage\n",
	"cart.go":     "package main\n\n// cart logic\n",
	"README.md":   "# shop\n",
}

// demoParams halves the default timers so failover shows up within a few seconds.
func demoParams() *agora.Params {
	p := agora.NewParams()
	p.HeartbeatMillis /= 2
	p.DeadMillis /= 2
	p.ReassignMillis /= 2
	p.LeaseMillis /= 2
	p.RequestMillis /= 2
	return p
}

// room is the running demo: three nodes on one simulated network, or this laptop's node on a real one,
// and the event log the page shows.
type room struct {
	mu       sync.Mutex
	net      *agoranet.Network // nil on a real network, where faults are real too
	local    string            // on a real network, the one node running here
	params   *agora.Params
	policy   *agora.Policy
	ids      []string
	nodes    map[string]*agora.Node // a killed node is missing until restarted
	dirs     map[string]string
	isolated string
	hold     time.Duration // how long a local edit stays open, so the page can show the lock
	events   []string
	seen     map[string]agora.Snapshot // what the last poll saw, to log what changed
	lead     agora.Snapshot
}

// newRoom starts o, p1 and p2 with the demo files on o, splits once everyone has joined, and returns
// once every node holds its files and a lease, so the first click on the page works.
func newRoom(params *agora.Params) (*room, error) {
	r := &room{
		net:    agoranet.NewNetwork(),
		params: params,
		policy: agora.DefaultPolicy(),
		ids:    []string{"o", "p1", "p2"},
		nodes:  make(map[string]*agora.Node),
		dirs:   make(map[string]string),
	}
	r.policy.Shared = []string{"go.mod"}
	for _, id := range r.ids {
		dir, err := os.MkdirTemp("", "agora-"+id+"-")
		if err != nil {
			return nil, err
		}
		r.dirs[id] = dir
	}
	for path, data := range demoFiles {
		if err := os.WriteFile(filepath.Join(r.dirs["o"], path), []byte(data), 0644); err != nil {
			return nil, err
		}
	}
	for _, id := range r.ids {
		r.start(id, id == "o")
	}
	o := r.nodes["o"]
	if !waitUntil(10*time.Second, func() bool { return len(o.Members()) == len(r.ids) }) {
		return nil, errors.New("peers never joined")
	}
	if err := o.Split(); err != nil {
		return nil, err
	}
	version, _ := o.Roster()
	if !waitUntil(10*time.Second, func() bool {
		for _, n := range r.nodes {
			if s := n.Snapshot(); s.Version != version || !s.Leased {
				return false
			}
		}
		return true
	}) {
		return nil, errors.New("the split never settled")
	}
	r.log("o split %d files across the room", len(demoFiles))
	return r, nil
}

// newUDPRoom runs this laptop's node over UDP at id, the other laptops at peers. The orchestrator starts
// with the demo files and splits them when its page's Split button is pressed, once everyone has joined.
func newUDPRoom(params *agora.Params, id string, peers []string, orch bool) (*room, error) {
	ids := slices.Sorted(slices.Values(append([]string{id}, peers...)))
	e, err := agoraudp.Listen(id, ids)
	if err != nil {
		return nil, err
	}
	dir, err := os.MkdirTemp("", "agora-")
	if err != nil {
		return nil, err
	}
	if orch {
		for path, data := range demoFiles {
			if err := os.WriteFile(filepath.Join(dir, path), []byte(data), 0644); err != nil {
				return nil, err
			}
		}
	}
	r := &room{params: params, policy: agora.DefaultPolicy(), local: id, ids: ids,
		nodes: make(map[string]*agora.Node), dirs: map[string]string{id: dir}}
	r.policy.Shared = []string{"go.mod"}
	r.nodes[id] = agora.NewNode(id, e, dir, orch, params, r.policy, nil)
	return r, nil
}

// start runs id as a node on its own dir.
func (r *room) start(id string, isOrch bool) {
	r.nodes[id] = agora.NewNode(id, r.net.Endpoint(id), r.dirs[id], isOrch, r.params, r.policy, nil)
}

// close stops every node and removes their dirs.
func (r *room) close() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, n := range r.nodes {
		n.Close()
	}
	for _, dir := range r.dirs {
		os.RemoveAll(dir)
	}
}

// waitUntil polls cond until it holds or the timeout passes.
func waitUntil(timeout time.Duration, cond func() bool) bool {
	for deadline := time.Now().Add(timeout); !cond(); time.Sleep(20 * time.Millisecond) {
		if time.Now().After(deadline) {
			return false
		}
	}
	return true
}

// log adds a timestamped line to the event log, the caller holds r.mu.
func (r *room) log(format string, args ...any) {
	r.events = append(r.events, time.Now().Format("15:04:05  ")+fmt.Sprintf(format, args...))
	if len(r.events) > 50 {
		r.events = r.events[1:]
	}
}

// state is everything the page draws.
type state struct {
	Lead    string // "" while no orchestrator has a majority
	Epoch   int
	Nodes   []nodeState
	Files   []fileState
	Events  []string
	Isolate string
	Local   string // set on a real network, where only this node can be driven
}

// nodeState is one node's card.
type nodeState struct {
	ID, Role, Status string
	Lease            float64 // share of a full lease left
	Epoch, Inbox     int
}

// fileState is one row of the ownership table.
type fileState struct {
	Path, Owner     string
	Shared, Editing bool
}

// state snapshots every running node, logs what changed since the last poll and builds the page's view.
func (r *room) state() state {
	r.mu.Lock()
	defer r.mu.Unlock()
	snaps := make(map[string]agora.Snapshot)
	for id, n := range r.nodes {
		snaps[id] = n.Snapshot()
	}
	lead := leadOf(snaps)
	r.logChanges(snaps, lead)
	s := state{Epoch: lead.Epoch, Events: slices.Clone(r.events), Isolate: r.isolated, Local: r.local}
	if lead.IsOrch {
		s.Lead = lead.ID
	} else if r.net == nil {
		// on a real network all we know is who our own node follows
		s.Lead = lead.Orch
	}
	for _, id := range r.ids {
		snap, up := snaps[id]
		ns := nodeState{ID: id, Role: "peer", Status: "ok", Epoch: snap.Epoch, Inbox: snap.Inbox}
		switch {
		case !up && r.net == nil:
			// another laptop: all we know is what our own node thinks of it
			ns.Status = map[bool]string{true: "remote", false: "away"}[slices.Contains(lead.Members, id)]
			if lead.Orch == id {
				ns.Role = "orchestrator"
			}
		case !up:
			ns.Role, ns.Status = "", "dead"
		case snap.IsOrch:
			ns.Role = "orchestrator"
		}
		if lead.IsOrch && lead.Standby == id && ns.Status != "dead" {
			ns.Role = "standby"
		}
		switch {
		case up && id == r.isolated:
			ns.Status = "isolated"
		case up && !snap.Leased:
			ns.Status = "fenced"
		}
		if snap.IsOrch && snap.Leased {
			ns.Lease = 1
		} else if !snap.IsOrch {
			ns.Lease = min(1, float64(snap.LeaseLeft.Milliseconds())/float64(r.params.LeaseMillis))
		}
		s.Nodes = append(s.Nodes, ns)
	}
	for _, path := range slices.Sorted(maps.Keys(lead.Roster)) {
		owner := lead.Roster[path]
		s.Files = append(s.Files, fileState{
			Path: path, Owner: owner,
			Shared:  lead.IsOrch && owner == lead.ID,
			Editing: slices.Contains(snaps[owner].Editing, path),
		})
	}
	return s
}

// leadOf picks the orchestrator of the highest epoch, or without one the node furthest along.
func leadOf(snaps map[string]agora.Snapshot) agora.Snapshot {
	var lead agora.Snapshot
	for _, s := range snaps {
		if s.IsOrch && (!lead.IsOrch || s.Epoch > lead.Epoch) || !lead.IsOrch && s.Epoch > lead.Epoch {
			lead = s
		} else if lead.ID == "" {
			lead = s
		}
	}
	return lead
}

// logChanges writes down takeovers, files changing hands and lost leases since the last poll.
func (r *room) logChanges(snaps map[string]agora.Snapshot, lead agora.Snapshot) {
	prev := r.lead
	switch {
	case lead.IsOrch && prev.ID != "" && (!prev.IsOrch || lead.ID != prev.ID || lead.Epoch != prev.Epoch):
		r.log("%s leads the room at epoch %d", lead.ID, lead.Epoch)
	case !lead.IsOrch && prev.IsOrch:
		r.log("no orchestrator: edits pause until one wins a majority")
	}
	if lead.IsOrch && prev.IsOrch {
		for _, path := range slices.Sorted(maps.Keys(lead.Roster)) {
			if was, ok := prev.Roster[path]; ok && was != lead.Roster[path] {
				r.log("%s moved from %s to %s", path, was, lead.Roster[path])
			}
		}
	}
	for _, id := range r.ids {
		if old, ok := r.seen[id]; ok && old.Leased && !snaps[id].Leased && snaps[id].ID != "" {
			r.log("%s lost its lease and stops writing", id)
		}
	}
	r.seen, r.lead = snaps, lead
}

// request is one button press on the page.
type request struct{ Action, As, Path, Text string }

// act carries out a button press and returns a line for the event log and, for a read, the file.
func (r *room) act(q request) (msg, text string) {
	if r.net == nil && slices.Contains([]string{"kill", "restart", "isolate", "heal"}, q.Action) {
		return "faults are real on this network: quit a laptop's demo, or close its lid", ""
	}
	switch q.Action {
	case "kill":
		return r.kill(q.As), ""
	case "restart":
		return r.restart(q.As), ""
	case "isolate":
		return r.isolate(q.As), ""
	case "heal":
		r.mu.Lock()
		defer r.mu.Unlock()
		r.net.Heal()
		r.isolated = ""
		return "healed the network", ""
	case "split":
		lead := r.state().Lead
		r.mu.Lock()
		n := r.nodes[lead]
		r.mu.Unlock()
		if n == nil {
			return "no orchestrator to split the files", ""
		}
		return outcome(lead+" split the files across the room again", n.Split()), ""
	}
	r.mu.Lock()
	n, dir := r.nodes[q.As], r.dirs[q.As]
	r.mu.Unlock()
	if n == nil {
		return q.As + " is down", ""
	}
	switch q.Action {
	case "edit":
		return r.edit(n, q.As, dir, q.Path), ""
	case "read":
		data, err := n.Read(q.Path)
		if err != nil {
			return fmt.Sprintf("%s could not read %s: %v", q.As, q.Path, err), ""
		}
		return "", string(data)
	case "release":
		return outcome(q.As+" released "+q.Path, n.Release(q.Path)), ""
	case "done":
		return outcome(q.As+" handed all its files back", n.Done()), ""
	case "notice":
		return outcome(fmt.Sprintf("%s told everyone %q", q.As, q.Text), n.Broadcast(q.Text)), ""
	case "escalate":
		return outcome(fmt.Sprintf("%s escalated %q", q.As, q.Text), n.Escalate(q.Text)), ""
	case "inbox":
		var lines []string
		for _, note := range n.Inbox() {
			kind := ""
			if note.Escalated {
				kind = " (escalated)"
			}
			lines = append(lines, fmt.Sprintf("%s%s: %s", note.From, kind, note.Text))
		}
		return "", strings.Join(lines, "\n")
	}
	return "unknown action " + q.Action, ""
}

// outcome reports msg, or why it failed.
func outcome(msg string, err error) string {
	if err != nil {
		return fmt.Sprintf("%s: failed, %v", msg, err)
	}
	return msg
}

// edit adds a line to path as id: on its own disk if id owns it, otherwise as a request to the owner.
func (r *room) edit(n *agora.Node, id, dir, path string) string {
	s := n.Snapshot()
	line := fmt.Sprintf("// edited by %s at %s\n", id, time.Now().Format("15:04:05"))
	switch owner := s.Roster[path]; owner {
	case id:
		if err := n.BeginEdit(path); err != nil {
			return fmt.Sprintf("%s could not edit %s: %v", id, path, err)
		}
		full := filepath.Join(dir, filepath.FromSlash(path))
		data, _ := os.ReadFile(full)
		os.WriteFile(full, append(data, line...), 0644)
		time.Sleep(r.hold)
		return outcome(id+" edited "+path, n.EndEdit(path))
	case s.Orch:
		// an empty old text matches at the start, so the patch puts the line first
		return outcome(id+" patched the shared "+path, n.RequestShared(path, "", line))
	default:
		return outcome(fmt.Sprintf("%s asked %s to edit %s", id, owner, path), n.RequestEdit(path, "", line))
	}
}

// kill crashes id: its packets stop and its node is gone.
func (r *room) kill(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := r.nodes[id]
	if n == nil {
		return id + " is already down"
	}
	r.net.Kill(id)
	delete(r.nodes, id)
	n.Close()
	return "killed " + id
}

// restart brings id back as a fresh node on an empty disk, the way a crashed laptop comes back.
func (r *room) restart(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.nodes[id] != nil {
		return id + " is already up"
	}
	os.RemoveAll(r.dirs[id])
	dir, err := os.MkdirTemp("", "agora-"+id+"-")
	if err != nil {
		return fmt.Sprintf("could not restart %s: %v", id, err)
	}
	r.dirs[id] = dir
	r.net.Revive(id)
	r.start(id, false)
	return "restarted " + id + " on an empty disk"
}

// isolate cuts id off from the other two.
func (r *room) isolate(id string) string {
	r.mu.Lock()
	defer r.mu.Unlock()
	others := slices.DeleteFunc(slices.Clone(r.ids), func(m string) bool { return m == id })
	r.net.Partition([]string{id}, others)
	r.isolated = id
	return "cut " + id + " off from the room"
}

// handler serves the page, its state and its buttons.
func (r *room) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(page)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		json.NewEncoder(w).Encode(r.state())
	})
	mux.HandleFunc("POST /api/do", func(w http.ResponseWriter, req *http.Request) {
		var q request
		if err := json.NewDecoder(req.Body).Decode(&q); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		msg, text := r.act(q)
		if msg != "" {
			r.mu.Lock()
			r.log("%s", msg)
			r.mu.Unlock()
		}
		json.NewEncoder(w).Encode(map[string]string{"Msg": msg, "Text": text})
	})
	return mux
}

// main runs the room and serves its page until killed.
func main() {
	addr := flag.String("addr", "localhost:8080", "where to serve the page")
	udp := flag.String("udp", "", "run one node over UDP at this laptop's ip:port instead of the 3-node simulation")
	peers := flag.String("peers", "", "with -udp: the other laptops' ip:port, comma separated")
	orch := flag.Bool("orch", false, "with -udp: start as the orchestrator, holding the demo files")
	watch := flag.String("watch", "", "watch agent nodes instead of running any: their APIs as name=url, comma separated")
	flag.Parse()
	if *watch != "" {
		log.Printf("Agora agents page on http://%s", *addr)
		log.Fatal(http.ListenAndServe(*addr, newWatcher(*watch).handler()))
	}
	var r *room
	var err error
	if *udp != "" {
		r, err = newUDPRoom(demoParams(), *udp, strings.Split(*peers, ","), *orch)
	} else {
		r, err = newRoom(demoParams())
	}
	if err != nil {
		log.Fatal(err)
	}
	r.hold = 1500 * time.Millisecond
	log.Printf("Agora demo on http://%s", *addr)
	log.Fatal(http.ListenAndServe(*addr, r.handler()))
}
