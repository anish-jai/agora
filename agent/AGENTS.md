# Working inside an Agora room

Your working dir is one Agora node's dir (`agora status` prints it as `dir`). The project is split
across several agents: every file has exactly one owner node, and only the owner writes it. Talk to
your node with the `agora` command (it uses `$AGORA_API`, default `http://127.0.0.1:7070`). Paths
are relative to the node's dir, like `api/server.go`.

## Rules

1. Before changing a file, run `agora owner P`.
2. `"mine": true`: run `agora begin P`, edit the file with your normal tools, then `agora end P`.
   Always run `agora end P`, even if the edit or a build fails: until then other agents' reads wait.
3. Not yours: never write it on disk. Run `agora edit P OLD NEW`, where OLD is a small snippet
   copied exactly from `agora read P` (its first occurrence is replaced by NEW). Keep snippets to a
   few lines; prefer several small edits over one big one.
4. Exit 1 with `409 edit declined` means OLD is no longer in the file: `agora read P`, rebuild the
   snippet from the fresh text and retry. If it still fails, or the change needs the owner's judgment,
   `agora escalate "what you need and why"` and move on.
5. Other 409s (`not the owner`, `lease expired`, `edit already in progress`): ownership is moving or
   the room is recovering. Wait a few seconds, re-check `agora owner P`, retry. 500 means a timeout
   or a broken node: retry once, then escalate.
6. Read other agents' files with `agora read P`, not from disk: only your own files are current there.
7. Run `agora inbox` between tasks and act on what it says. Use `agora broadcast "..."` for news
   everyone needs (an API you changed, a file you finished), `agora escalate` for decisions.
8. When your task is finished, run `agora done` to hand your files back to the orchestrator.

Other commands: `agora status`, `agora roster` (every file and its owner), `agora release P`.

## Starting 3 nodes for 3 agents on one laptop

Build once (Go 1.27), from `src/github.com/cmu440`: `go build -o ~/bin/agora ./agent` (any dir on PATH).
The orchestrator's dir is a plain copy of the project's sources (no `.git`, no build output: files
travel in 60 KB UDP datagrams). The other dirs start empty and get their files at the split.

```sh
ROOM=127.0.0.1:9000-9002
agora serve -addr 127.0.0.1:9000 -room $ROOM -orch -dir ~/room/proj -api 127.0.0.1:7070 -split 3 &
agora serve -addr 127.0.0.1:9001 -room $ROOM -dir ~/room/agent1 -api 127.0.0.1:7071 &
agora serve -addr 127.0.0.1:9002 -room $ROOM -dir ~/room/agent2 -api 127.0.0.1:7072 &
agora roster    # once it lists every file, start one agent per node:
cd ~/room/proj   && AGORA_API=http://127.0.0.1:7070 claude
cd ~/room/agent1 && AGORA_API=http://127.0.0.1:7071 claude
cd ~/room/agent2 && AGORA_API=http://127.0.0.1:7072 claude
```

Without `-split 3`, run `agora split` against the orchestrator once `agora status` lists 3 members.

## Across laptops

Every laptop uses the same `-room` (and the same timer flags if any), its own LAN IP as `-addr`, and
keeps the API on the default `127.0.0.1:7070`, so agents need no `AGORA_API`. Allow UDP 9000 in.

```sh
ROOM=10.0.0.2:9000,10.0.0.3:9000,10.0.0.4:9000
agora serve -addr 10.0.0.2:9000 -room $ROOM -orch -dir ~/room/proj -split 3   # laptop 1
agora serve -addr 10.0.0.3:9000 -room $ROOM -dir ~/room/work                  # laptop 2
agora serve -addr 10.0.0.4:9000 -room $ROOM -dir ~/room/work                  # laptop 3
```

Stop a node with Ctrl-C. Run `agora done` first, or the room reassigns its files after `-dead` + `-reassign`.
