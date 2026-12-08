// A benchmark for one Agora room spread over several laptops on a LAN. Every laptop runs its share of
// the room's nodes, and the one with -drive seeds the files, splits them and measures read and edit
// latency, idle bytes per heartbeat, false failovers and, with -kill, how long a crashed owner takes to go.

package main

import (
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"maps"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agorarun"
)

// config is one laptop's run: the room, its share of it and what to measure.
type config struct {
	room, mine   []string // every node's address, and the ones this process runs
	drive, kill  bool
	idle, wait   time.Duration // wait: how long the driver waits for the room to come up
	reads, edits int
	params       *agora.Params
}

// laptop is this process's running nodes, by address.
type laptop struct {
	c     config
	nodes map[string]*agorarun.Running
}

// stats is the count, median and p99 in ms of some latencies, taken like reportLatency in agora's
// benchmarks, and how many of the timed calls failed.
type stats struct {
	n, errs  int
	p50, p99 float64
}

// results is what the driver measured. Bytes are per heartbeat, peerBeat averaged over our other nodes.
type results struct {
	c                            config
	readLocal, readRemote, edit  stats
	orchBeat, peerBeat, roomBeat float64
	rosterChanges, orchChanges   int
	dropped                      int64 // datagrams our sockets dropped, too big or unread, by the idle window's end
	victim                       string
	failover                     time.Duration
}

// start runs this laptop's nodes, the first as orchestrator if it drives.
func start(c config) (*laptop, error) {
	if len(c.mine) == 0 {
		return nil, errors.New("no nodes here: pass -host as one of the room's IPs, or -mine")
	}
	for _, addr := range c.mine {
		if !slices.Contains(c.room, addr) {
			return nil, fmt.Errorf("%s is not in the room", addr)
		}
	}
	l := &laptop{c: c, nodes: make(map[string]*agorarun.Running)}
	for i, addr := range c.mine {
		r, err := agorarun.Start(agorarun.Config{Addr: addr, Room: c.room, Orch: c.drive && i == 0, Params: c.params})
		if err != nil {
			l.close()
			return nil, err
		}
		l.nodes[addr] = r
	}
	return l, nil
}

// close stops every node still running here.
func (l *laptop) close() {
	for _, r := range l.nodes {
		r.Close()
	}
}

// drive seeds one 10 KB file per node, splits once the room is up and runs every measurement.
func (l *laptop) drive() (*results, error) {
	c, res := l.c, &results{c: l.c}
	orch := l.nodes[c.mine[0]]
	data := []byte(strings.Repeat("0123456789abcdef", 640))
	for i := range c.room {
		if err := os.WriteFile(filepath.Join(orch.Dir, fmt.Sprintf("f%03d.txt", i)), data, 0644); err != nil {
			return nil, err
		}
	}
	version, err := agorarun.SplitWhenJoined(orch.Node, len(c.room), c.wait)
	if err != nil {
		return nil, err
	}
	_, roster := orch.Node.Roster()
	var local, remote []string
	for _, path := range slices.Sorted(maps.Keys(roster)) {
		switch owner := roster[path]; {
		case owner == c.mine[0]:
			// the reader's own file is a disk read, not a request
		case l.nodes[owner] != nil:
			local = append(local, path)
		default:
			remote = append(remote, path)
		}
	}
	// ours are ready on the split's roster with a lease, the others once each owner serves a read
	// and a no-op edit, which needs its lease too
	if !agorarun.WaitUntil(c.wait, func() bool {
		for _, r := range l.nodes {
			if s := r.Node.Snapshot(); s.Version < version || !s.Leased {
				return false
			}
		}
		for _, path := range remote {
			if _, err := orch.Node.Read(path); err != nil || orch.Node.RequestEdit(path, "", "") != nil {
				return false
			}
		}
		return true
	}) {
		return nil, errors.New("the room never got the split and its leases")
	}
	read := func(path string) error { _, err := orch.Node.Read(path); return err }
	res.readLocal, res.readRemote = timeOps(c.reads, local, read), timeOps(c.reads, remote, read)
	// an empty old text matches anywhere, so every patch applies
	res.edit = timeOps(c.edits, remote, func(path string) error { return orch.Node.RequestEdit(path, "", "x") })
	l.idle(res)
	if c.kill {
		return res, l.killOwner(res)
	}
	return res, nil
}

// timeOps runs op n times round the paths, timing the calls that work and counting those that fail.
func timeOps(n int, paths []string, op func(path string) error) stats {
	var samples []time.Duration
	failed := 0
	for i := 0; i < n && len(paths) > 0; i++ {
		start := time.Now()
		if err := op(paths[i%len(paths)]); err != nil {
			failed++
			continue
		}
		samples = append(samples, time.Since(start))
	}
	if len(samples) == 0 {
		return stats{errs: failed}
	}
	slices.Sort(samples)
	at := func(q float64) float64 {
		return float64(samples[int(q*float64(len(samples)-1))]) / float64(time.Millisecond)
	}
	return stats{len(samples), failed, at(0.5), at(0.99)}
}

// idle sends no requests for c.idle and counts our nodes' bytes per heartbeat, then any roster or
// orchestrator change, each a false failover since nothing failed.
func (l *laptop) idle(res *results) {
	c, orch := l.c, l.nodes[l.c.mine[0]].Node
	beat := time.Duration(c.params.HeartbeatMillis) * time.Millisecond
	// let the edits' checkpoints and their acks settle first
	time.Sleep(2 * beat)
	sent := func() map[string]int64 {
		m := make(map[string]int64)
		for addr, r := range l.nodes {
			m[addr] = r.UDP.BytesSent()
		}
		return m
	}
	before, first := sent(), orch.Snapshot()
	time.Sleep(c.idle)
	after, last := sent(), orch.Snapshot()
	beats := float64(c.idle) / float64(beat)
	for addr, r := range l.nodes {
		res.dropped += r.UDP.Dropped()
		if addr != c.mine[0] {
			res.peerBeat += float64(after[addr]-before[addr]) / beats / float64(len(l.nodes)-1)
		}
	}
	res.orchBeat = float64(after[c.mine[0]]-before[c.mine[0]]) / beats
	// the whole room, guessing the other processes' peers send what ours do
	res.roomBeat = res.orchBeat + float64(len(c.room)-1)*res.peerBeat
	// a dropped member bumps the roster, a lost orchestrator the epoch
	res.rosterChanges, res.orchChanges = last.Version-first.Version, last.Epoch-first.Epoch
}

// killOwner closes the last of our non-orchestrator nodes that owns a file and times until the
// orchestrator's roster no longer lists it.
func (l *laptop) killOwner(res *results) error {
	c, orch := l.c, l.nodes[l.c.mine[0]].Node
	owns := func(addr string) bool {
		_, roster := orch.Roster()
		return slices.Contains(slices.Collect(maps.Values(roster)), addr)
	}
	for _, addr := range c.mine[1:] {
		if owns(addr) {
			res.victim = addr
		}
	}
	if res.victim == "" {
		return errors.New("-kill needs a second node here that owns a file")
	}
	victim := l.nodes[res.victim]
	delete(l.nodes, res.victim)
	start := time.Now()
	victim.Close()
	limit := 10 * time.Duration(c.params.DeadMillis+c.params.ReassignMillis) * time.Millisecond
	// poll far more often than WaitUntil so short failovers measure well
	for owns(res.victim) {
		if time.Since(start) > limit {
			return fmt.Errorf("%s still owned files after %v", res.victim, limit)
		}
		time.Sleep(100 * time.Microsecond)
	}
	res.failover = time.Since(start)
	return nil
}

// ms formats one of s's latencies, "na" if nothing was measured.
func (s stats) ms(v float64) string {
	if s.n == 0 {
		return "na"
	}
	return fmt.Sprintf("%.2f", v)
}

// print writes the readable table and then the one-line key=value summary.
func (r *results) print(w io.Writer) {
	c, p := r.c, r.c.params
	fmt.Fprintf(w, "lanbench: %d nodes, %d here, heartbeat %d dead %d reassign %d lease %d request %d ms\n",
		len(c.room), len(c.mine), p.HeartbeatMillis, p.DeadMillis, p.ReassignMillis, p.LeaseMillis, p.RequestMillis)
	fmt.Fprintf(w, "%-32s %6s %9s %9s %7s\n", "metric", "n", "p50 ms", "p99 ms", "errors")
	row := func(name string, s stats) {
		fmt.Fprintf(w, "%-32s %6d %9s %9s %7d\n", name, s.n, s.ms(s.p50), s.ms(s.p99), s.errs)
	}
	row("read, owner in this process", r.readLocal)
	row("read, owner in another process", r.readRemote)
	row("edit, owner in another process", r.edit)
	fmt.Fprintf(w, "idle %v, bytes/heartbeat: orchestrator %.0f, peer %.0f, room estimate %.0f\n", c.idle, r.orchBeat, r.peerBeat, r.roomBeat)
	fmt.Fprintf(w, "false failovers: %d roster changes, %d orchestrator changes; %d datagrams dropped here\n", r.rosterChanges, r.orchChanges, r.dropped)
	failover := "na"
	if r.victim != "" {
		failover = fmt.Sprint(r.failover.Milliseconds())
		fmt.Fprintf(w, "failover: %s killed, out of the roster in %s ms (dead+reassign %d)\n", r.victim, failover, p.DeadMillis+p.ReassignMillis)
	}
	fmt.Fprintf(w, "nodes=%d here=%d heartbeat=%d dead=%d reassign=%d lease=%d read_local_p50=%s read_local_p99=%s "+
		"read_remote_p50=%s read_remote_p99=%s edit_p50=%s edit_p99=%s read_errors=%d edit_errors=%d bytes_beat_orch=%.0f "+
		"bytes_beat_peer=%.0f bytes_beat_room=%.0f false_failovers=%d udp_dropped=%d failover_ms=%s\n",
		len(c.room), len(c.mine), p.HeartbeatMillis, p.DeadMillis, p.ReassignMillis, p.LeaseMillis,
		r.readLocal.ms(r.readLocal.p50), r.readLocal.ms(r.readLocal.p99), r.readRemote.ms(r.readRemote.p50),
		r.readRemote.ms(r.readRemote.p99), r.edit.ms(r.edit.p50), r.edit.ms(r.edit.p99), r.readLocal.errs+r.readRemote.errs,
		r.edit.errs, r.orchBeat, r.peerBeat, r.roomBeat, r.rosterChanges+r.orchChanges, r.dropped, failover)
}

// main runs this laptop's nodes, then on the driver the benchmark, everywhere else until Ctrl-C.
func main() {
	log.SetFlags(0)
	roomSpec := flag.String("room", "", `every node, the same on each laptop, like "10.0.0.2:9000-9003,10.0.0.3:9000-9003"`)
	host := flag.String("host", "", "this laptop's IP as written in -room, it runs the room's nodes there")
	mineSpec := flag.String("mine", "", "the nodes to run here instead of every one on -host")
	c := config{}
	flag.BoolVar(&c.drive, "drive", false, "seed, split and measure; exactly one laptop drives")
	flag.BoolVar(&c.kill, "kill", false, "end by killing one of this laptop's file owners and timing the failover")
	flag.DurationVar(&c.idle, "idle", 30*time.Second, "idle window for bandwidth and false failovers")
	flag.DurationVar(&c.wait, "wait", 2*time.Minute, "how long the driver waits for the room to come up")
	flag.IntVar(&c.reads, "reads", 200, "reads of each kind")
	flag.IntVar(&c.edits, "edits", 100, "edit requests")
	c.params = agorarun.ParamFlags(flag.CommandLine)
	flag.Parse()
	var err error
	if c.room, err = agorarun.ParseRoom(*roomSpec); err != nil {
		log.Fatalf("lanbench: -room: %v", err)
	}
	c.mine = agorarun.OnHost(c.room, *host)
	if *mineSpec != "" {
		if c.mine, err = agorarun.ParseRoom(*mineSpec); err != nil {
			log.Fatalf("lanbench: -mine: %v", err)
		}
	}
	l, err := start(c)
	if err != nil {
		log.Fatalf("lanbench: %v", err)
	}
	defer l.close()
	if !c.drive {
		fmt.Printf("lanbench: %d of %d nodes up, %s to %s, Ctrl-C to stop\n", len(c.mine), len(c.room), c.mine[0], c.mine[len(c.mine)-1])
		stop := make(chan os.Signal, 1)
		signal.Notify(stop, os.Interrupt)
		<-stop
		return
	}
	fmt.Printf("lanbench: driving %d nodes here, waiting up to %v for all %d\n", len(c.mine), c.wait, len(c.room))
	res, err := l.drive()
	if res != nil {
		res.print(os.Stdout)
	}
	if err != nil {
		l.close()
		log.Fatalf("lanbench: %v", err)
	}
}
