package main

import (
	"encoding/json"
	"fmt"
	"maps"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agorarun"
)

// TestPlanSplit checks PLAN.md's block picks owners by folder and glob, the first line wins, the plan and
// files no line takes stay with the orchestrator, the agent's own files are never split, and a dead
// node's files come back to the orchestrator.
func TestPlanSplit(t *testing.T) {
	room := []string{"10.0.0.2:9000", "10.0.0.2:9001", "10.0.0.3:9000", "10.0.0.3:9001"}
	dir := t.TempDir()
	policy := roomPolicy(room[0], dir, room)
	files := []string{"go.mod", "main.go", "store.go", "store_test.go", "handlers.go", "handlers_test.go",
		"static/index.html", "static/app.js", "PLAN.md", "AGENTS.md", "CLAUDE.md", ".claude/settings.json"}
	if got := policy.Split(append([]string{}, files...), room); len(got) != 9 {
		t.Fatalf("without a plan, round robin over the 9 project files, got %v", got)
	}
	os.WriteFile(filepath.Join(dir, planFile), []byte("# Plan\n\nStorage keeps tasks in memory.\n\n```agora\n"+
		"10.0.0.2:9001  store.go  store_test.go\n10.0.0.3:9000  handlers*.go   # the api\n10.0.0.3:9001  static/  handlers.go\n```\n"), 0644)
	// 10.0.0.3:9001 never joined, so static/ stays with the orchestrator
	got := policy.Split(append([]string{}, files...), room[:3])
	want := map[string]string{
		"go.mod": room[0], "main.go": room[0], "PLAN.md": room[0], "store.go": room[1], "store_test.go": room[1],
		"handlers.go": room[2], "handlers_test.go": room[2], "static/index.html": room[0], "static/app.js": room[0],
	}
	if !maps.Equal(got, want) {
		t.Fatalf("split %v, want %v", got, want)
	}
	if owner := policy.Reassign("store.go", room[1:]); owner != room[0] {
		t.Fatalf("a dead node's file went to %s, not the orchestrator", owner)
	}
	for _, bad := range []string{"no block\n", "```agora\n10.0.0.9:9000 a.go\n```\n", "```agora\n10.0.0.2:9001\n```\n", "```agora\n10.0.0.2:9001 [\n```\n"} {
		if _, err := parsePlan(bad, room); err == nil {
			t.Errorf("parsePlan took %q", bad)
		}
	}
}

// TestIntegrationPlannedRoom runs a 4-node room the way the demo does: the first split waits for the last
// node, the lead's PLAN.md decides who owns what, a re-split for a new file leaves owners and an open edit
// alone, a dead node's files go to the lead, and after the lead dies its successor still splits by the plan.
func TestIntegrationPlannedRoom(t *testing.T) {
	room, _ := agorarun.ParseRoom("127.0.0.1:40010-40013")
	params := &agora.Params{HeartbeatMillis: 50, DeadMillis: 300, ReassignMillis: 150, LeaseMillis: 250, RequestMillis: 500}
	dirs, nodes, apis := make([]string, 4), make([]*agorarun.Running, 4), make([]string, 4)
	start := func(i int) {
		r, err := agorarun.Start(agorarun.Config{Addr: room[i], Room: room, Dir: dirs[i], Orch: i == 0, Params: params,
			Policy: roomPolicy(room[i], dirs[i], room)})
		if err != nil {
			t.Fatal(err)
		}
		srv := httptest.NewServer(newAPI(r.Node, room[i], dirs[i], room))
		t.Cleanup(srv.Close)
		nodes[i], apis[i] = r, srv.URL
	}
	for i := range dirs {
		dirs[i] = t.TempDir()
	}
	for _, f := range []string{"go.mod", "types.go", "store.go", "handlers.go", "static/app.js", "AGENTS.md"} {
		os.MkdirAll(filepath.Join(dirs[0], "static"), 0755)
		os.WriteFile(filepath.Join(dirs[0], f), []byte("// "+f+"\n"), 0644)
	}
	os.WriteFile(filepath.Join(dirs[0], planFile), []byte("```agora\n"+room[1]+" store*.go\n"+room[2]+" handlers*.go\n"+room[3]+" static/\n```\n"), 0644)
	for i := range 3 {
		start(i)
	}
	defer func() {
		for _, r := range nodes {
			if r != nil {
				r.Close()
			}
		}
	}()
	split := make(chan string)
	go func() { code, out := call(t, apis[0], "POST", "/split", nil); split <- fmt.Sprintf("%d %s", code, out) }()
	select {
	case out := <-split:
		t.Fatalf("split ran with 3 of 4 nodes: %s", out)
	case <-time.After(300 * time.Millisecond):
	}
	start(3)
	if out := <-split; !strings.HasPrefix(out, "200") {
		t.Fatalf("split: %s", out)
	}
	owners := func(api string) map[string]string {
		var r struct{ Owners map[string]string }
		_, out := call(t, api, "GET", "/roster", nil)
		json.Unmarshal([]byte(out), &r)
		return r.Owners
	}
	want := map[string]string{"go.mod": room[0], "types.go": room[0], "PLAN.md": room[0], "store.go": room[1],
		"handlers.go": room[2], "static/app.js": room[3]}
	settled := func(api string, want map[string]string) bool {
		return agorarun.WaitUntil(5*time.Second, func() bool { return maps.Equal(owners(api), want) })
	}
	if !settled(apis[3], want) {
		t.Fatalf("roster %v, want %v", owners(apis[3]), want)
	}
	// the lead adds a file mid-edit and splits again: nobody's files move and the open edit carries on
	agorarun.WaitUntil(5*time.Second, func() bool { return nodes[1].Node.Snapshot().Leased })
	if code, out := call(t, apis[1], "POST", "/begin", body{Path: "store.go"}); code != 200 {
		t.Fatalf("begin: %d %s", code, out)
	}
	os.WriteFile(filepath.Join(dirs[0], "store_mem.go"), []byte("// store_mem.go\n"), 0644)
	if code, out := call(t, apis[0], "POST", "/split", nil); code != 200 {
		t.Fatalf("re-split: %d %s", code, out)
	}
	want["store_mem.go"] = room[1]
	if !settled(apis[2], want) {
		t.Fatalf("after the re-split %v, want %v", owners(apis[2]), want)
	}
	if code, out := call(t, apis[1], "POST", "/end", body{Path: "store.go"}); code != 200 {
		t.Fatalf("the open edit broke across the re-split: %d %s", code, out)
	}
	// the frontend dies and its files go to the lead, not to another specialist
	nodes[3].Close()
	nodes[3] = nil
	want["static/app.js"] = room[0]
	if !settled(apis[2], want) {
		t.Fatalf("after the frontend died %v, want %v", owners(apis[2]), want)
	}
	// the frontend comes back, then the lead dies: storage takes over as the standby, 3 of 4 being a
	// majority, and splits by the mirrored plan, handing the frontend its files again
	start(3)
	if !agorarun.WaitUntil(5*time.Second, func() bool { return len(nodes[0].Node.Members()) == 4 }) {
		t.Fatal("the frontend never rejoined")
	}
	nodes[0].Close()
	nodes[0] = nil
	if !agorarun.WaitUntil(10*time.Second, func() bool { return nodes[1].Node.Snapshot().IsOrch }) {
		t.Fatal("storage never took over")
	}
	if !agorarun.WaitUntil(10*time.Second, func() bool {
		code, _ := call(t, apis[1], "POST", "/split", nil)
		return code == 200
	}) || !strings.Contains(readAction(t, apis[1]), "by PLAN.md") {
		t.Fatalf("split after the takeover: %q", readAction(t, apis[1]))
	}
	for f, owner := range want {
		if owner != room[2] {
			want[f] = room[1]
		}
	}
	want["static/app.js"] = room[3]
	if !settled(apis[2], want) {
		t.Fatalf("after the takeover %v, want %v", owners(apis[2]), want)
	}
}

// readAction returns the last action an agent's API recorded.
func readAction(t *testing.T, api string) string {
	var s struct{ Actions []action }
	_, out := call(t, api, "GET", "/status", nil)
	json.Unmarshal([]byte(out), &s)
	if len(s.Actions) == 0 {
		return ""
	}
	return s.Actions[len(s.Actions)-1].Text
}
