// The agent API: one node's HTTP face, so a coding agent can ask who owns a file, edit it under the
// room's rules and pass notices, with curl or the agora client subcommands. JSON in and out, except /read.

package main

import (
	"encoding/json"
	"io"
	"net/http"
	"path"
	"path/filepath"
	"strings"

	"github.com/cmu440/agora"
)

// conflicts are the error texts that mean the room said no for now, not that something broke.
// agora's errors are unexported, so their messages are all there is to match.
var conflicts = []string{"edit declined", "not the owner", "has no owner", "lease expired", "edit already in progress",
	"no edit in progress", "not one of the orchestrator's files", "not the orchestrator", "handover in progress"}

// body is every POST's JSON, each endpoint reading the fields it needs.
type body struct {
	Path string `json:"path,omitempty"`
	Old  string `json:"old,omitempty"`
	New  string `json:"new,omitempty"`
	Text string `json:"text,omitempty"`
}

// api serves one node's endpoints.
type api struct {
	node    *agora.Node
	id, dir string
}

// newAPI returns the HTTP handler for node, whose id is its address and whose files live in dir.
func newAPI(node *agora.Node, id, dir string) http.Handler {
	a := &api{node, id, dir}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, struct {
			agora.Snapshot
			Dir string `json:"dir"`
		}{a.node.Snapshot(), a.dir})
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
	act(mux, "/begin", "path", func(b body) error { return a.node.BeginEdit(b.Path) })
	act(mux, "/end", "path", func(b body) error { return a.node.EndEdit(b.Path) })
	act(mux, "/edit", "path", a.edit)
	act(mux, "/release", "path", func(b body) error { return a.node.Release(b.Path) })
	act(mux, "/done", "", func(body) error { return a.node.Done() })
	act(mux, "/broadcast", "text", func(b body) error { return a.node.Broadcast(b.Text) })
	act(mux, "/escalate", "text", func(b body) error { return a.node.Escalate(b.Text) })
	act(mux, "/split", "", func(body) error { return a.node.Split() })
	return mux
}

// edit patches a file we don't hold through its owner, the orchestrator's own files through RequestShared.
func (a *api) edit(b body) error {
	if owner := a.node.Owner(b.Path); owner != "" && owner == a.node.Snapshot().Orch {
		return a.node.RequestShared(b.Path, b.Old, b.New)
	}
	return a.node.RequestEdit(b.Path, b.Old, b.New)
}

// act adds a POST endpoint that decodes the body, checks the field it needs and replies ok or do's error.
func act(mux *http.ServeMux, route, need string, do func(body) error) {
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
		if err := do(b); err != nil {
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
