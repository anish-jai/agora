// The agora command. "agora serve" runs one node of a room over UDP and its HTTP API, and every other
// subcommand is a small client of that API, so a coding agent in the node's dir can follow the room's
// rules from a shell.

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"time"

	"github.com/anish-jai/agora/agorarun"
)

// usage lists the subcommands.
const usage = `usage:
  agora serve -addr IP:PORT -room SPEC [-orch] [-dir PATH] [-api 127.0.0.1:7070] [-split N] [-heartbeat ms ...]
  agora status | roster | inbox | done | split
  agora owner P | read P | begin P | end P | release P
  agora edit P OLD NEW
  agora broadcast TEXT | escalate TEXT
the client talks to $AGORA_API, default http://127.0.0.1:7070`

// args is how many arguments each client subcommand takes.
var args = map[string]int{"status": 0, "roster": 0, "inbox": 0, "done": 0, "split": 0, "owner": 1, "read": 1,
	"begin": 1, "end": 1, "release": 1, "edit": 3, "broadcast": 1, "escalate": 1}

// main runs serve or one client subcommand, exiting 1 on any error.
func main() {
	if len(os.Args) > 1 && os.Args[1] == "serve" {
		if err := serve(os.Args[2:]); err != nil {
			log.Fatal(err)
		}
		return
	}
	base := os.Getenv("AGORA_API")
	if base == "" {
		base = "http://127.0.0.1:7070"
	}
	if err := client(base, os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "agora:", err)
		os.Exit(1)
	}
}

// serve starts this laptop's node and serves its API until interrupted.
func serve(argv []string) error {
	fs := flag.NewFlagSet("serve", flag.ExitOnError)
	addr := fs.String("addr", "", "this node's ip:port as the other nodes reach it, also its id")
	spec := fs.String("room", "", "every node's ip:port, like 10.0.0.2:9000-9002,10.0.0.3:9000")
	orch := fs.Bool("orch", false, "start as the orchestrator, holding the files in -dir")
	dir := fs.String("dir", "", "the files this node serves, a fresh temp dir removed on exit if empty")
	listen := fs.String("api", "127.0.0.1:7070", "where to serve the HTTP API")
	split := fs.Int("split", 0, "with -orch: split the files once this many nodes joined, otherwise POST /split")
	params := agorarun.ParamFlags(fs)
	fs.Parse(argv)
	room, err := agorarun.ParseRoom(*spec)
	if err != nil {
		return fmt.Errorf("-room: %v", err)
	}
	// resolved the same way as the room, so the id matches what the others see
	self, err := agorarun.ParseRoom(*addr)
	if err != nil || len(self) != 1 || !slices.Contains(room, self[0]) {
		return fmt.Errorf("-addr %q must be one address in -room", *addr)
	}
	if *split > 0 && !*orch {
		return errors.New("-split needs -orch")
	}
	// the policy reads the plan from the dir, so it has to exist before the node starts
	if *dir == "" {
		if *dir, err = os.MkdirTemp("", "agora-"); err != nil {
			return err
		}
		defer os.RemoveAll(*dir)
	}
	if *dir, err = filepath.Abs(*dir); err != nil {
		return err
	}
	if err := os.MkdirAll(*dir, 0755); err != nil {
		return err
	}
	// listen first so a taken port fails before the node joins the room
	ln, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	r, err := agorarun.Start(agorarun.Config{Addr: self[0], Room: room, Dir: *dir, Orch: *orch, Params: params,
		Policy: roomPolicy(self[0], *dir, room)})
	if err != nil {
		ln.Close()
		return err
	}
	defer r.Close()
	if *split > 0 {
		go func() {
			version, err := agorarun.SplitWhenJoined(r.Node, *split, time.Hour)
			if err != nil {
				log.Printf("split: %v", err)
				return
			}
			log.Printf("split the files across %d nodes, roster version %d", *split, version)
		}()
	}
	srv := &http.Server{Handler: newAPI(r.Node, self[0], r.Dir, room)}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		srv.Close()
	}()
	log.Printf("node %s in a room of %d, files in %s, API on http://%s", self[0], len(room), r.Dir, ln.Addr())
	if err := srv.Serve(ln); err != http.ErrServerClosed {
		return err
	}
	return nil
}

// client runs one subcommand against the API at base and prints the reply to out.
func client(base string, argv []string, out io.Writer) error {
	if len(argv) == 0 {
		return errors.New(usage)
	}
	if n, ok := args[argv[0]]; !ok || n != len(argv)-1 {
		return errors.New("bad command\n" + usage)
	}
	cmd, rest := argv[0], argv[1:]
	var resp *http.Response
	var err error
	switch cmd {
	case "status", "roster", "inbox":
		resp, err = http.Get(base + "/" + cmd)
	case "owner", "read":
		resp, err = http.Get(base + "/" + cmd + "?path=" + url.QueryEscape(rest[0]))
	default:
		var b body
		switch {
		case cmd == "broadcast" || cmd == "escalate":
			b.Text = rest[0]
		case cmd == "edit":
			b.Path, b.Old, b.New = rest[0], rest[1], rest[2]
		case len(rest) == 1:
			b.Path = rest[0]
		}
		data, _ := json.Marshal(b)
		resp, err = http.Post(base+"/"+cmd, "application/json", bytes.NewReader(data))
	}
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		var e struct{ Error string }
		if json.Unmarshal(data, &e) != nil || e.Error == "" {
			e.Error = strings.TrimSpace(string(data))
		}
		return fmt.Errorf("%d %s", resp.StatusCode, e.Error)
	}
	_, err = out.Write(data)
	return err
}
