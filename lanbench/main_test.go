package main

import (
	"flag"
	"strings"
	"testing"
	"time"

	"github.com/anish-jai/agora/agorarun"
)

// TestIntegrationTwoLaptops runs a 6-node room as two processes' halves on localhost, one driving
// with -kill, and checks every measurement came out sane.
func TestIntegrationTwoLaptops(t *testing.T) {
	room, err := agorarun.ParseRoom("127.0.0.1:41100-41105")
	if err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	params := agorarun.ParamFlags(fs)
	// dead is a few heartbeats more than the usual test timers, so the race detector can't fake a failure
	fs.Parse([]string{"-heartbeat", "50", "-dead", "300", "-reassign", "150", "-lease", "250", "-request", "500"})
	base := config{room: room, idle: time.Second, wait: 10 * time.Second, reads: 30, edits: 20, params: params}
	other, driver := base, base
	other.mine = room[3:]
	driver.mine, driver.drive, driver.kill = room[:3], true, true
	l2, err := start(other)
	if err != nil {
		t.Fatal(err)
	}
	defer l2.close()
	l1, err := start(driver)
	if err != nil {
		t.Fatal(err)
	}
	defer l1.close()
	res, err := l1.drive()
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	res.print(&out)
	t.Log("\n" + out.String())
	for name, s := range map[string]stats{"local read": res.readLocal, "remote read": res.readRemote, "edit": res.edit} {
		if s.n == 0 || s.errs != 0 || s.p50 <= 0 || s.p99 < s.p50 {
			t.Errorf("%s: %+v", name, s)
		}
	}
	if res.orchBeat <= 0 || res.peerBeat <= 0 {
		t.Errorf("bytes per beat: orchestrator %.0f, peer %.0f", res.orchBeat, res.peerBeat)
	}
	if res.rosterChanges != 0 || res.orchChanges != 0 {
		t.Errorf("false failovers on an idle room: %d roster changes, %d orchestrator changes", res.rosterChanges, res.orchChanges)
	}
	if res.victim == "" || res.failover <= 0 {
		t.Errorf("failover: killed %q after %v", res.victim, res.failover)
	}
	if !strings.Contains(out.String(), "nodes=6 ") || strings.Contains(out.String(), "failover_ms=na") {
		t.Errorf("summary line missing or incomplete:\n%s", out.String())
	}
}
