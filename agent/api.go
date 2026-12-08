// The agent API: one node's HTTP face, so a coding agent can ask who owns a file, edit it under the
// room's rules and pass notices, with curl or the agora client subcommands. JSON in and out, except /read.
// /status also lists the agent's last few actions, so the agents page can show who patched what.

package main

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/anish-jai/agora/agora"
	"github.com/anish-jai/agora/agorarun"
)

// conflicts are the error texts that mean the room said no for now, not that something broke.
// agora's errors are unexported, so their messages are all there is to match.
var conflicts = []string{"edit declined", "not the owner", "has no owner", "lease expired", "edit already in progress",
	"no edit in progress", "not one of the orchestrator's files", "not the orchestrator", "handover in progress",
	"nodes joined", planFile}

// joinWait is how long the first split waits for the whole room.
var joinWait = 30 * time.Second

// body is every POST's JSON, each endpoint reading the fields it needs.
type body struct {
	Path string `json:"path,omitempty"`
	Old  string `json:"old,omitempty"`
	New  string `json:"new,omitempty"`
	Text string `json:"text,omitempty"`
}

// action is one thing the agent did through the API, numbered so a watcher sees each once.
type action struct {
	Seq  int    `json:"seq"`
	Text string `json:"text"`
}

// api serves one node's endpoints.
type api struct {
	node    *agora.Node
	id, dir string
	room    []string
	mu      sync.Mutex
	actions []action // the last 20
	seq     int
}

// newAPI returns the HTTP handler for node, whose id is its address in room and whose files live in dir.
func newAPI(node *agora.Node, id, dir string, room []string) http.Handler {
	a := &api{node: node, id: id, dir: dir, room: room}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		a.mu.Lock()
		actions := append([]action{}, a.actions...)
		a.mu.Unlock()
		reply(w, http.StatusOK, struct {
			agora.Snapshot
			Dir     string   `json:"dir"`
			Actions []action `json:"actions"`
		}{a.node.Snapshot(), a.dir, actions})
	})
	mux.HandleFunc("GET /roster", func(w http.ResponseWriter, _ *http.Request) {
		version, owners := a.node.Roster()
		reply(w, http.StatusOK, map[string]any{"version": version, "owners": owners})
	})
	mux.HandleFunc("GET /owner", func(w http.ResponseWriter, r *http.Request) {
		if p, ok := cleanPath(w, r.URL.Query().Get("path")); ok {
			owner := a.node.Owner(p)
			reply(w, http.StatusOK, map[string]any{"path": p, "owner": owner, "mine": owner == a.id})
		}
	})
	mux.HandleFunc("GET /read", func(w http.ResponseWriter, r *http.Request) {
		p, ok := cleanPath(w, r.URL.Query().Get("path"))
		if !ok {
			return
		}
		data, err := a.node.Read(p)
		if err != nil {
			fail(w, err)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write(data)
	})
	mux.HandleFunc("GET /inbox", func(w http.ResponseWriter, _ *http.Request) {
		notes := a.node.Inbox()
		if notes == nil {
			notes = []agora.Notice{}
		}
		reply(w, http.StatusOK, notes)
	})
	a.act(mux, "/begin", "path", func(b body) (string, error) { return "", a.node.BeginEdit(b.Path) })
	a.act(mux, "/end", "path", func(b body) (string, error) { return "", a.node.EndEdit(b.Path) })
	a.act(mux, "/edit", "path", a.edit)
	a.act(mux, "/release", "path", func(b body) (string, error) {
		return "released " + b.Path, a.node.Release(b.Path)
	})
	a.act(mux, "/done", "", func(body) (string, error) { return "handed all its files back", a.node.Done() })
	a.act(mux, "/broadcast", "text", func(b body) (string, error) {
		return fmt.Sprintf("told everyone: %q", b.Text), a.node.Broadcast(b.Text)
	})
	a.act(mux, "/escalate", "text", func(b body) (string, error) {
		return fmt.Sprintf("asked the orchestrator: %q", b.Text), a.node.Escalate(b.Text)
	})
	a.act(mux, "/split", "", a.split)
	return mux
}

// edit patches a file we don't hold through its owner, the orchestrator's own files through RequestShared.
// A declined patch is worth showing too, it is the room keeping two writers apart.
func (a *api) edit(b body) (string, error) {
	owner := a.node.Owner(b.Path)
	var err error
	if owner != "" && owner == a.node.Snapshot().Orch {
		err = a.node.RequestShared(b.Path, b.Old, b.New)
	} else {
		err = a.node.RequestEdit(b.Path, b.Old, b.New)
	}
	switch {
	case err == nil:
		return fmt.Sprintf("patched %s, owned by %s", b.Path, owner), nil
	case strings.Contains(err.Error(), "edit declined"):
		return fmt.Sprintf("had a patch to %s declined by %s, the text changed", b.Path, owner), err
	}
	return "", err
}

// split checks the plan, waits for the whole room the first time, since only the nodes there then get
// a vote, and splits.
func (a *api) split(body) (string, error) {
	s := a.node.Snapshot()
	if !s.IsOrch {
		return "", a.node.Split()
	}
	_, planned, err := readPlan(a.dir, a.room)
	if err != nil {
		return "", err
	}
	if !planned && a.node.Owner(planFile) != "" {
		// a successor gets the old orchestrator's files only once it is reaped
		return "", fmt.Errorf("%s is in the room but not on this node yet, split again in a few seconds", planFile)
	}
	if len(s.Cohort) == 0 && !agorarun.WaitUntil(joinWait, func() bool { return len(a.node.Members()) >= len(a.room) }) {
		return "", fmt.Errorf("only %d of %d nodes joined, start the rest and split again", len(a.node.Members()), len(a.room))
	}
	if err := a.node.Split(); err != nil {
		return "", err
	}
	if planned {
		return "split the files by " + planFile, nil
	}
	return "split the files round robin, there is no " + planFile, nil
}

// record keeps one action for /status.
func (a *api) record(text string) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.seq++
	a.actions = append(a.actions, action{a.seq, text})
	if len(a.actions) > 20 {
		a.actions = a.actions[1:]
	}
}

// act adds a POST endpoint that decodes the body, checks the field it needs, runs do and replies ok or
// its error. What do says it did is recorded when it worked, and for a declined patch.
func (a *api) act(mux *http.ServeMux, route, need string, do func(body) (string, error)) {
	mux.HandleFunc("POST "+route, func(w http.ResponseWriter, r *http.Request) {
		var b body
		// /done and /split may come with no body at all
		if err := json.NewDecoder(r.Body).Decode(&b); err != nil && err != io.EOF {
			reply(w, http.StatusBadRequest, map[string]string{"error": "bad json: " + err.Error()})
			return
		}
		ok := true
		switch need {
		case "path":
			b.Path, ok = cleanPath(w, b.Path)
		case "text":
			if ok = b.Text != ""; !ok {
				reply(w, http.StatusBadRequest, map[string]string{"error": "missing text"})
			}
		}
		if !ok {
			return
		}
		text, err := do(b)
		if text != "" && (err == nil || strings.Contains(text, "declined")) {
			a.record(text)
		}
		if err != nil {
			fail(w, err)
			return
		}
		reply(w, http.StatusOK, map[string]bool{"ok": true})
	})
}

// cleanPath turns p into the roster's form, relative with slashes, or replies 400 if it is missing or
// leaves the node's dir.
func cleanPath(w http.ResponseWriter, p string) (string, bool) {
	p = path.Clean(filepath.ToSlash(p))
	if p == "." || !filepath.IsLocal(p) {
		reply(w, http.StatusBadRequest, map[string]string{"error": "path must be relative to the node's dir"})
		return "", false
	}
	return p, true
}

// fail replies with err, 409 if the room declined it and 500 otherwise.
func fail(w http.ResponseWriter, err error) {
	code := http.StatusInternalServerError
	for _, c := range conflicts {
		if strings.Contains(err.Error(), c) {
			code = http.StatusConflict
		}
	}
	reply(w, code, map[string]string{"error": err.Error()})
}

// reply writes v as indented JSON with status code.
func reply(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(v)
}
