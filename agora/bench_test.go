// Benchmarks for the proposal's metrics. Each reports the median and p99 of what it times in milliseconds,
// next to Go's mean ns/op. They run on the test timers, so failover times scale with those, not the defaults.

package agora

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/anish-jai/agora/agoranet"
)

// reportLatency adds the median and p99 of samples to the benchmark's results.
func reportLatency(b *testing.B, samples []time.Duration) {
	slices.Sort(samples)
	at := func(q float64) float64 {
		return float64(samples[int(q*float64(len(samples)-1))]) / float64(time.Millisecond)
	}
	b.ReportMetric(at(0.5), "p50-ms")
	b.ReportMetric(at(0.99), "p99-ms")
}

// pollUntil waits for cond, checking far more often than waitFor so short waits measure well.
func pollUntil(b *testing.B, cond func() bool, what string) {
	start := time.Now()
	for !cond() {
		if time.Since(start) > 10*time.Second {
			b.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(100 * time.Microsecond)
	}
}

// BenchmarkRead times remote Reads of a 10 KB file in rooms of 2 to 8 nodes, clean and at 1% drop.
func BenchmarkRead(b *testing.B) {
	for _, drop := range []int{0, 1} {
		for size := 2; size <= 8; size++ {
			b.Run(fmt.Sprintf("drop=%d/size=%d", drop, size), func(b *testing.B) {
				net := agoranet.NewNetwork()
				benchReads(b, newTestRoom(b, net, size-1), func() { net.SetDropPercent(drop) })
			})
		}
	}
}

// BenchmarkReadUDP times the same reads over real UDP sockets on localhost, in rooms of 3, 5 and 8.
func BenchmarkReadUDP(b *testing.B) {
	for _, size := range []int{3, 5, 8} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			benchReads(b, newUDPRoom(b, size-1), func() {})
		})
	}
}

// benchReads seeds a 10 KB file, splits, runs faults and times one node reading it from its owner.
func benchReads(b *testing.B, r *testRoom, faults func()) {
	const path = "bench.txt"
	data := strings.Repeat("x", 10*1024)
	if err := os.WriteFile(filepath.Join(r.dirs[r.ids[0]], path), []byte(data), 0644); err != nil {
		b.Fatalf("seeding %s: %v", path, err)
	}
	_, roster := r.splitAndWait()
	reader := r.ids[0]
	if roster[path] == reader {
		reader = r.ids[1]
	}
	// faults go on after the split so setup time stays out of the numbers
	faults()
	n := r.nodes[reader]
	samples := make([]time.Duration, 0, b.N)
	b.ResetTimer()
	for range b.N {
		start := time.Now()
		got, err := n.Read(path)
		samples = append(samples, time.Since(start))
		if err != nil || len(got) != len(data) {
			b.Fatalf("%s reading %s from %s: %d bytes, %v", reader, path, roster[path], len(got), err)
		}
	}
	reportLatency(b, samples)
}

// BenchmarkEditRequest times cross-owner edit requests in a room of 3 at 0, 1 and 10% drop.
func BenchmarkEditRequest(b *testing.B) {
	for _, drop := range []int{0, 1, 10} {
		b.Run(fmt.Sprintf("drop=%d", drop), func(b *testing.B) {
			r := newTestRoom(b, agoranet.NewNetwork(), 2)
			_, roster := r.splitAndWait()
			path := ownedBy(b, roster, "p2")
			r.net.SetDropPercent(drop)
			samples := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for range b.N {
				start := time.Now()
				// an empty old text matches anywhere, so every patch applies
				if err := r.nodes["p1"].RequestEdit(path, "", "x"); err != nil {
					b.Fatalf("edit request: %v", err)
				}
				samples = append(samples, time.Since(start))
			}
			reportLatency(b, samples)
		})
	}
}

// BenchmarkOwnerFailover times an owner's crash until a live member holds its file, for three dead timers.
func BenchmarkOwnerFailover(b *testing.B) {
	for _, dead := range []int{400, 800, 1200} {
		b.Run(fmt.Sprintf("dead=%dms", dead), func(b *testing.B) {
			params := testParams()
			params.DeadMillis = dead
			var samples []time.Duration
			for range b.N {
				b.StopTimer()
				r := newRoom(b, agoranet.NewNetwork(), 2, params)
				_, roster := r.splitAndWait()
				path := ownedBy(b, roster, "p2")
				b.StartTimer()
				start := time.Now()
				r.kill("p2")
				pollUntil(b, func() bool {
					heir := r.nodes["o"].Owner(path)
					return heir != "p2" && r.nodes[heir].Owner(path) == heir
				}, path+" at a new owner")
				samples = append(samples, time.Since(start))
				b.StopTimer()
				r.close()
			}
			reportLatency(b, samples)
		})
	}
}

// BenchmarkRosterPropagation times a split until every node holds the new roster, in rooms of 2 to 8.
func BenchmarkRosterPropagation(b *testing.B) {
	for size := 2; size <= 8; size++ {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			r := newTestRoom(b, agoranet.NewNetwork(), size-1)
			r.splitAndWait()
			o := r.nodes["o"]
			samples := make([]time.Duration, 0, b.N)
			b.ResetTimer()
			for range b.N {
				start := time.Now()
				if err := o.Split(); err != nil {
					b.Fatalf("split: %v", err)
				}
				version, _ := o.Roster()
				pollUntil(b, func() bool {
					for _, n := range r.nodes {
						if v, _ := n.Roster(); v < version {
							return false
						}
					}
					return true
				}, fmt.Sprintf("every node on roster version %d", version))
				samples = append(samples, time.Since(start))
			}
			reportLatency(b, samples)
		})
	}
}

// BenchmarkBandwidth measures bytes sent per heartbeat period in rooms of 2 to 8, idle and with an
// owner editing every heartbeat. Per heartbeat, so it carries over to the default 1 s timers.
func BenchmarkBandwidth(b *testing.B) {
	for _, editing := range []bool{false, true} {
		for size := 2; size <= 8; size++ {
			b.Run(fmt.Sprintf("editing=%v/size=%d", editing, size), func(b *testing.B) {
				r := newTestRoom(b, agoranet.NewNetwork(), size-1)
				_, roster := r.splitAndWait()
				path := ownedBy(b, roster, "p1")
				beat := time.Duration(r.params.HeartbeatMillis) * time.Millisecond
				const beats = 10
				var bytes int64
				b.ResetTimer()
				for range b.N {
					before := r.net.BytesSent()
					for i := range beats {
						if editing {
							r.editOnce("p1", path, fmt.Sprintf("edit %d\n", i))
						}
						time.Sleep(beat)
					}
					bytes += r.net.BytesSent() - before
				}
				b.ReportMetric(float64(bytes)/float64(b.N*beats), "bytes/beat")
			})
		}
	}
}

// BenchmarkOrchFailover times an orchestrator crash until a peer holds a lease from the successor, in rooms of 3, 5 and 7.
func BenchmarkOrchFailover(b *testing.B) {
	for _, size := range []int{3, 5, 7} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			var samples []time.Duration
			for range b.N {
				b.StopTimer()
				r := newTestRoom(b, agoranet.NewNetwork(), size-1)
				r.splitAndWait()
				p := r.params
				b.StartTimer()
				start := time.Now()
				r.kill("o")
				pollUntil(b, func() bool {
					// the old orchestrator went quiet DeadMillis ago at least, so this much lease is a new one
					s := r.nodes["p2"].Snapshot()
					return s.Epoch >= 1 && s.LeaseLeft > time.Duration(p.LeaseMillis-p.DeadMillis)*time.Millisecond
				}, "p2 leased by the successor")
				samples = append(samples, time.Since(start))
				b.StopTimer()
				r.close()
			}
			reportLatency(b, samples)
		})
	}
}

// BenchmarkHandover times a planned handover with 50 files until a peer follows the new orchestrator,
// in rooms of 3, 5 and 7.
func BenchmarkHandover(b *testing.B) {
	for _, size := range []int{3, 5, 7} {
		b.Run(fmt.Sprintf("size=%d", size), func(b *testing.B) {
			var samples []time.Duration
			for range b.N {
				b.StopTimer()
				r := newTestRoom(b, agoranet.NewNetwork(), size-1)
				for i := len(seedFiles); i < 50; i++ {
					os.WriteFile(filepath.Join(r.dirs["o"], fmt.Sprintf("f%02d.txt", i)), []byte("file\n"), 0644)
				}
				r.splitAndWait()
				b.StartTimer()
				start := time.Now()
				if err := r.nodes["o"].Handover("p1"); err != nil {
					b.Fatalf("handover: %v", err)
				}
				pollUntil(b, func() bool {
					s := r.nodes["p2"].Snapshot()
					return s.Orch == "p1" && s.Epoch >= 1
				}, "p2 following p1")
				samples = append(samples, time.Since(start))
				b.StopTimer()
				r.close()
			}
			reportLatency(b, samples)
		})
	}
}
