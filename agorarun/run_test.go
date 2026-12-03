package agorarun

import (
	"flag"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// TestParseRoom checks ranges expand, hosts resolve to IPs and the room comes back sorted.
func TestParseRoom(t *testing.T) {
	room, err := ParseRoom("127.0.0.1:9001-9002, localhost:9000,127.0.0.1:9001")
	if err != nil {
		t.Fatalf("ParseRoom: %v", err)
	}
	want := []string{"127.0.0.1:9000", "127.0.0.1:9001", "127.0.0.1:9002"}
	if !slices.Equal(room, want) {
		t.Fatalf("room %v, want %v", room, want)
	}
	for _, bad := range []string{"127.0.0.1", "127.0.0.1:9002-9001", "127.0.0.1:x"} {
		if _, err := ParseRoom(bad); err == nil {
			t.Errorf("ParseRoom(%q) took a bad spec", bad)
		}
	}
	if got := OnHost([]string{"10.0.0.2:1", "10.0.0.3:1", "10.0.0.2:2"}, "10.0.0.2"); !slices.Equal(got, []string{"10.0.0.2:1", "10.0.0.2:2"}) {
		t.Fatalf("OnHost %v", got)
	}
}

// TestParamFlags checks the flags fill in the Params and leave the rest at the defaults.
func TestParamFlags(t *testing.T) {
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	p := ParamFlags(fs)
	if err := fs.Parse([]string{"-dead", "750"}); err != nil {
		t.Fatal(err)
	}
	if p.DeadMillis != 750 || p.HeartbeatMillis != 1000 {
		t.Fatalf("params %+v", *p)
	}
}

// TestStartSplitsOverUDP runs a 3-node room on localhost and checks every file reaches an owner.
func TestStartSplitsOverUDP(t *testing.T) {
	room, err := ParseRoom("127.0.0.1:39400-39402")
	if err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("t", flag.ContinueOnError)
	params := ParamFlags(fs)
	fs.Parse([]string{"-heartbeat", "50", "-dead", "150", "-reassign", "150", "-lease", "200", "-request", "200"})
	orchDir := t.TempDir()
	for _, f := range []string{"a.go", "b.go", "c.go"} {
		os.WriteFile(filepath.Join(orchDir, f), []byte("package x\n"), 0644)
	}
	nodes := make(map[string]*Running)
	for i, addr := range room {
		c := Config{Addr: addr, Room: room, Orch: i == 0, Params: params}
		if c.Orch {
			c.Dir = orchDir
		}
		r, err := Start(c)
		if err != nil {
			t.Fatalf("Start %s: %v", addr, err)
		}
		nodes[addr] = r
		defer r.Close()
	}
	version, err := SplitWhenJoined(nodes[room[0]].Node, len(room), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if !WaitUntil(5*time.Second, func() bool {
		for _, r := range nodes {
			if v, roster := r.Node.Roster(); v != version || len(roster) != 3 {
				return false
			}
		}
		return true
	}) {
		t.Fatal("the split never reached every node")
	}
	if nodes[room[0]].UDP.BytesSent() == 0 {
		t.Fatal("the orchestrator's socket counted no bytes")
	}
}
