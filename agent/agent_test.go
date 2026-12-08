package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agorarun"
)

// call sends one request to an API and returns the status and body; a non-nil v goes as JSON.
func call(t *testing.T, base, method, route string, v any) (int, string) {
	data, _ := json.Marshal(v)
	req, _ := http.NewRequest(method, base+route, bytes.NewReader(data))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("%s %s: %v", method, route, err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

// TestIntegrationAgentAPI runs a 3-node room over UDP and drives a peer through the HTTP API alone.
func TestIntegrationAgentAPI(t *testing.T) {
	room, _ := agorarun.ParseRoom("127.0.0.1:40000-40002")
	params := &agora.Params{HeartbeatMillis: 50, DeadMillis: 150, ReassignMillis: 150, LeaseMillis: 200, RequestMillis: 200}
	orchDir := t.TempDir()
	for _, f := range []string{"a.go", "b.go", "c.go"} {
		os.WriteFile(filepath.Join(orchDir, f), []byte("package x\n"), 0644)
	}
	var nodes []*agorarun.Running
	var apis []string
	for i, addr := range room {
		c := agorarun.Config{Addr: addr, Room: room, Orch: i == 0, Params: params}
		if c.Orch {
			c.Dir = orchDir
		}
		r, err := agorarun.Start(c)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()
		srv := httptest.NewServer(newAPI(r.Node, addr, r.Dir, room))
		defer srv.Close()
		nodes, apis = append(nodes, r), append(apis, srv.URL)
	}
	agorarun.WaitUntil(5*time.Second, func() bool { return len(nodes[0].Node.Members()) == 3 })
	if code, out := call(t, apis[0], "POST", "/split", nil); code != 200 {
		t.Fatalf("split: %d %s", code, out)
	}
	if !agorarun.WaitUntil(5*time.Second, func() bool {
		for _, r := range nodes {
			if s := r.Node.Snapshot(); len(s.Roster) != 3 || !s.Leased {
				return false
			}
		}
		return true
	}) {
		t.Fatal("the split never settled")
	}
	// p1 works on its own file and on one p2 owns, through its API only
	p1, p2 := apis[1], apis[2]
	var roster struct{ Owners map[string]string }
	_, out := call(t, p1, "GET", "/roster", nil)
	json.Unmarshal([]byte(out), &roster)
	var mine, theirs string
	for path, owner := range roster.Owners {
		if owner == room[1] {
			mine = path
		} else if owner == room[2] {
			theirs = path
		}
	}
	var buf bytes.Buffer
	if err := client(p1, []string{"owner", mine}, &buf); err != nil || !strings.Contains(buf.String(), `"mine": true`) {
		t.Fatalf("owner %s: %v %s", mine, err, buf.String())
	}
	steps := []struct {
		base, method, route string
		body                any
		code                int
		want                string
	}{
		{p1, "GET", "/read?path=" + theirs, nil, 200, "package x\n"},
		{p1, "POST", "/begin", body{Path: theirs}, 409, "not the owner"},
		{p1, "POST", "/begin", body{Path: mine}, 200, "ok"},
		{p1, "POST", "/end", body{Path: mine}, 200, "ok"}, // the file is rewritten between begin and end
		{p2, "GET", "/read?path=" + mine, nil, 200, "package mine\n"},
		{p1, "POST", "/edit", body{Path: theirs, Old: "x", New: "y"}, 200, "ok"},
		{p1, "POST", "/edit", body{Path: theirs, Old: "x", New: "z"}, 409, "edit declined"},
		{p2, "GET", "/read?path=" + theirs, nil, 200, "package y\n"},
		{p1, "POST", "/edit", body{Path: "../etc"}, 400, "relative"},
		{p1, "POST", "/release", body{Path: mine}, 200, "ok"},
		{p1, "GET", "/owner?path=" + mine, nil, 200, room[0]},
		{p1, "POST", "/broadcast", body{Text: "hello room"}, 200, "ok"},
	}
	for i, s := range steps {
		if i == 3 {
			os.WriteFile(filepath.Join(nodes[1].Dir, mine), []byte("package mine\n"), 0644)
		}
		if code, out := call(t, s.base, s.method, s.route, s.body); code != s.code || !strings.Contains(out, s.want) {
			t.Fatalf("%s %s: %d %q, want %d %q", s.method, s.route, code, out, s.code, s.want)
		}
	}
	if !agorarun.WaitUntil(5*time.Second, func() bool {
		_, out := call(t, p2, "GET", "/inbox", nil)
		return strings.Contains(out, "hello room")
	}) {
		t.Fatal("the broadcast never reached p2's inbox")
	}
}
