# Working inside an Agora room

Your working dir is one Agora node's dir (`agora status` prints it as `dir`). The project is split
across several agents: every file has exactly one owner node, and only the owner writes it. Talk to
your node with the `agora` command (it uses `$AGORA_API`, default `http://127.0.0.1:7070`). Paths
are relative to the node's dir, like `api/server.go`.

## Rules for every agent

1. Until the lead splits the files, your dir is empty: run `agora roster` every few seconds and wait.
   Then `agora read PLAN.md`: it says what each specialist builds and which files it owns.
2. Before changing a file, run `agora owner P`.
3. `"mine": true`: run `agora begin P`, edit the file with your normal tools, then `agora end P`.
   Always run `agora end P`, even if the edit fails: until then other agents' reads wait.
4. Not yours: never write it on disk. Run `agora edit P OLD NEW`, where OLD is a small snippet
   copied exactly from `agora read P` (its first occurrence is replaced by NEW). Keep snippets to a
   few lines; prefer several small edits over one big one.
5. Exit 1 with `409 edit declined` means OLD is no longer in the file: `agora read P`, rebuild the
   snippet from the fresh text and retry. If it still fails, `agora escalate "what you need and why"`.
6. Other 409s (`not the owner`, `lease expired`, `edit already in progress`): ownership is moving or
   the room is recovering. Wait a few seconds, re-check `agora owner P`, retry. 500: retry once.
7. Read other agents' files with `agora read P`, not from disk: only your own files are current there.
8. Need a file nobody has? Don't create it: `agora escalate "please add P for ..."`. Only the lead adds files.
9. Run `agora inbox` between steps and act on it. `agora broadcast "..."` news everyone needs, like an
   API you changed. You can't build the whole project in your dir, so keep to what PLAN.md gives you.
10. When your part is finished, `agora done` hands your files back to the lead for assembly.

## The lead (the orchestrator's agent)

1. Read the brief. Write the skeleton: every file the project needs, each a stub saying what goes in
   it, plus the shared types all specialists code against (they live with you, everyone patches them
   through `agora edit`).
2. Write `PLAN.md`: a short section per specialist (what to build, which files), then one block the
   split reads, a node address and its files per line, from `agora status` and the brief:

   ```agora
   10.0.0.2:9001  store*.go
   10.0.0.3:9000  handlers*.go
   10.0.0.3:9001  static/
   ```

   A pattern ending in `/` takes a folder, others are globs, the first matching line wins. Files no
   line takes stay with you as shared files.
3. `agora split`. The first split waits for every node to join; a 409 names what's wrong, fix and retry.
4. While they build: answer `agora inbox`. To add a file, create it in your dir, then `agora split`
   again: files already handed out stay where they are. If `agora inbox` says a node dropped out, its
   files are back with you: finish them yourself, or split again once it has restarted.
5. When every specialist has run `agora done`, every file is in your dir: build, run, fix, report.

If `agora status` ever shows you as orchestrator and you weren't the lead, the lead is gone: you are
the lead now. Finish your own files, then take over its duties (a 409 about PLAN.md: wait, retry).

## Starting a room: 4 nodes on 2 laptops

`room/room.sh` does all of this: `room/room.sh local` runs the 4 nodes on one laptop, `room/room.sh a
A_IP B_IP` and `room/room.sh b A_IP B_IP` split them across two. It sets up each node's dir under
`~/room` (its role in `CLAUDE.md`, these rules, the lead's `BRIEF.md`), starts the nodes and the agents
page, and prints the command that starts each agent. By hand:

Build once, from `src/github.com/cmu440`: `go build -o ~/bin/agora ./agent` (any dir on PATH). Every
laptop uses the same `-room` (and timer flags if any), its own LAN IP in `-addr`, one API port per
node. Allow incoming UDP when macOS asks. On one laptop, use 127.0.0.1 and four ports instead.

```sh
ROOM=10.0.0.2:9000-9001,10.0.0.3:9000-9001
# laptop A: the lead, whose dir holds only the brief, and one specialist
agora serve -addr 10.0.0.2:9000 -room $ROOM -orch -dir ~/room/lead -api 0.0.0.0:7070 &
agora serve -addr 10.0.0.2:9001 -room $ROOM -dir ~/room/storage -api 0.0.0.0:7071 &
# laptop B
agora serve -addr 10.0.0.3:9000 -room $ROOM -dir ~/room/api -api 0.0.0.0:7070 &
agora serve -addr 10.0.0.3:9001 -room $ROOM -dir ~/room/frontend -api 0.0.0.0:7071 &
# one agent per node dir, with AGORA_API set to its node, and the agents page:
go run ./demo -watch lead=http://10.0.0.2:7070,storage=http://10.0.0.2:7071,api=http://10.0.0.3:7070,frontend=http://10.0.0.3:7071
```

Files are sent in 60 KB UDP datagrams, so keep the project small and free of build output. Stop a
node with Ctrl-C; run `agora done` first, or the room reassigns its files after `-dead` + `-reassign`.
