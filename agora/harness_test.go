// A test room: a first orchestrator "o" and peers "p1".."pN" on one simulated network, each in its own
// temp dir, or the same on real UDP sockets on localhost.

package agora

import (
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
	"github.com/anish-jai/agora/agoraudp"
)

// seedFiles start out in the orchestrator's dir only, the nested one checks subdirectories survive the split.
var seedFiles = map[string]string{
	"README.md":      "agora test room\n",
	"main.go":        "package main\n",
	"notes/todo.txt": "write tests\n",
	"plan.txt":       "split, edit, checkpoint\n",
}

// testRoom is a running room plus what tests need to poke at it.
type testRoom struct {
	t      testing.TB
	net    *agoranet.Network // nil for a room on real sockets
	params *Params
	wlog   *WriteLog // shared by every node so all writes land on one clock
	ids    []string  // the first orchestrator first, then the peers
	nodes  map[string]*Node
	dirs   map[string]string
}

// testParams scales the timers down, keeping lease < dead + reassign.
// The lease spans ten heartbeats so a run of lost acks or a slow -race run doesn't fence a healthy peer.
func testParams() *Params {
	return &Params{
		HeartbeatMillis: 50,
		DeadMillis:      400,
		ReassignMillis:  200,
		LeaseMillis:     500,
		RequestMillis:   400,
	}
}

// newTestRoom starts an orchestrator and peers on net and waits until every peer has joined.
// Set faults on net before calling to test joining under loss.
func newTestRoom(t testing.TB, net *agoranet.Network, peers int) *testRoom {
	t.Helper()
	return newRoom(t, net, peers, testParams())
}

// newRoom is newTestRoom with the timers given, for benchmarks that vary them.
func newRoom(t testing.TB, net *agoranet.Network, peers int, params *Params) *testRoom {
	t.Helper()
	ids := []string{"o"}
	for i := 1; i <= peers; i++ {
		ids = append(ids, fmt.Sprintf("p%d", i))
	}
	return startRoom(t, net, ids, params, func(id string) transport { return net.Endpoint(id) })
}

// newUDPRoom is newTestRoom on real UDP sockets on localhost, each node's id is its socket's address.
func newUDPRoom(t testing.TB, peers int) *testRoom {
	t.Helper()
	var ids []string
	for range peers + 1 {
		// a socket on a free port, closed so the node can take the port over
		e, err := agoraudp.Listen("127.0.0.1:0", nil)
		if err != nil {
			t.Fatalf("finding a free port: %v", err)
		}
		ids = append(ids, e.ID())
		e.Close()
	}
	return startRoom(t, nil, ids, testParams(), func(id string) transport {
		e, err := agoraudp.Listen(id, ids)
		if err != nil {
			t.Fatalf("listening on %s: %v", id, err)
		}
		return e
	})
}

// startRoom runs a node per id, the first as orchestrator, each attached by attach, and waits until all
// have joined and hold a lease.
func startRoom(t testing.TB, net *agoranet.Network, ids []string, params *Params, attach func(id string) transport) *testRoom {
	t.Helper()
	r := &testRoom{
		t:      t,
		net:    net,
		params: params,
		wlog:   new(WriteLog),
		ids:    ids,
		nodes:  make(map[string]*Node),
		dirs:   make(map[string]string),
	}
	for _, id := range r.ids {
		r.dirs[id] = t.TempDir()
	}
	for path, data := range seedFiles {
		full := filepath.Join(r.dirs[ids[0]], filepath.FromSlash(path))
		os.MkdirAll(filepath.Dir(full), 0755)
		if err := os.WriteFile(full, []byte(data), 0644); err != nil {
			t.Fatalf("seeding %s: %v", path, err)
		}
	}
	for _, id := range r.ids {
		r.nodes[id] = NewNode(id, attach(id), r.dirs[id], id == ids[0], r.params, DefaultPolicy(), r.wlog)
	}
	t.Cleanup(r.close)
	// peers only learn the full member list from the next roster, so check the orchestrator's view
	waitFor(t, 2*time.Second, func() bool {
		members := r.nodes[ids[0]].Members()
		for _, id := range r.ids {
			if !slices.Contains(members, id) || !slices.Contains(r.nodes[id].Members(), id) {
				return false
			}
		}
		return true
	}, "every peer joined")
	// a fresh peer can't edit until its first heartbeat is acked
	waitFor(t, time.Second, func() bool {
		for _, n := range r.nodes {
			var ok bool
			n.inLoop(func() { ok = n.leased() })
			if !ok {
				return false
			}
		}
		return true
	}, "every peer holding a lease")
	return r
}

// waitFor polls cond until it holds, failing the test after timeout.
func waitFor(t testing.TB, timeout time.Duration, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", timeout, what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// splitAndWait splits on the orchestrator and waits until every node holds the same roster.
func (r *testRoom) splitAndWait() (int, map[string]string) {
	r.t.Helper()
	o := r.nodes[r.ids[0]]
	if err := o.Split(); err != nil {
		r.t.Fatalf("split: %v", err)
	}
	version, roster := o.Roster()
	r.waitRoster(version, roster)
	return version, roster
}

// waitRoster waits until every node reports exactly this roster version and map.
func (r *testRoom) waitRoster(version int, roster map[string]string) {
	r.t.Helper()
	waitFor(r.t, 2*time.Second, func() bool {
		for _, n := range r.nodes {
			v, got := n.Roster()
			if v != version || !maps.Equal(got, roster) {
				return false
			}
		}
		return true
	}, fmt.Sprintf("every node on roster version %d", version))
}

// close shuts every node down, so a benchmark that builds a room per iteration keeps only one running.
func (r *testRoom) close() {
	for id, n := range r.nodes {
		n.Close()
		delete(r.nodes, id)
	}
}

// kill crashes id: its packets stop and its node is closed and taken out of the room.
func (r *testRoom) kill(id string) {
	dead := r.nodes[id]
	delete(r.nodes, id)
	if r.net != nil {
		r.net.Kill(id)
	}
	dead.Close()
}

// orchestrator returns the running node that leads the highest epoch, failing if an epoch has two orchestrators.
func (r *testRoom) orchestrator() string {
	r.t.Helper()
	byEpoch := make(map[int]string)
	best := -1
	for id, n := range r.nodes {
		var isOrch bool
		var epoch int
		n.inLoop(func() { isOrch, epoch = n.isOrch, n.epoch })
		if !isOrch {
			continue
		}
		if other, taken := byEpoch[epoch]; taken {
			r.t.Fatalf("epoch %d has two orchestrators, %s and %s", epoch, other, id)
		}
		byEpoch[epoch] = id
		best = max(best, epoch)
	}
	return byEpoch[best]
}

// waitOrch waits until every running node follows one orchestrator at epoch atLeast or later, and returns it.
func (r *testRoom) waitOrch(atLeast int) (string, int) {
	r.t.Helper()
	var orch string
	var epoch int
	waitFor(r.t, 5*time.Second, func() bool {
		orch = r.orchestrator()
		if orch == "" {
			return false
		}
		epoch = epochOf(r.nodes[orch])
		for _, n := range r.nodes {
			var follows string
			var e int
			n.inLoop(func() { follows, e = n.orch, n.epoch })
			if follows != orch || e != epoch {
				return false
			}
		}
		return epoch >= atLeast
	}, fmt.Sprintf("one orchestrator at epoch %d or later", atLeast))
	return orch, epoch
}

// editOnce runs one BeginEdit, write, EndEdit cycle on id's copy of path.
func (r *testRoom) editOnce(id, path, data string) error {
	return r.editor(id)(path, data)
}

// editor returns id's editOnce bound to its node and dir now, for a goroutine that edits while the test
// kills or restarts other nodes.
func (r *testRoom) editor(id string) func(path, data string) error {
	n, dir := r.nodes[id], r.dirs[id]
	return func(path, data string) error {
		if err := n.BeginEdit(path); err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(path)), []byte(data), 0644); err != nil {
			r.t.Errorf("%s write %s: %v", id, path, err)
		}
		return n.EndEdit(path)
	}
}

// readFile returns path from id's dir, or "" if it is missing.
func (r *testRoom) readFile(id, path string) string {
	data, err := os.ReadFile(filepath.Join(r.dirs[id], filepath.FromSlash(path)))
	if err != nil {
		return ""
	}
	return string(data)
}
