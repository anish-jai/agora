# Agora

Agora lets a few people, or a few AI coding agents, work on the same project at the same time without
stepping on each other. Every file has exactly one owner at a time, ownership moves when someone crashes
or leaves, and nobody ever has to untangle a merge conflict afterwards.

I built this with [Shishir Dommeti](https://github.com/shishirdommeti) as our final project for CMU 15-440
(Distributed Systems), fall 2026. It's written in Go with only the standard library.

![The dashboard: three nodes, who owns each file, and one file being edited](docs/images/dashboard-editing.jpg)

## Why

When you run several coding agents on one repo today, they usually work in separate copies and you merge
at the end. You only find the conflicts once the work is done, and two agents can happily rewrite the
same function in incompatible ways.

Agora flips that around: instead of fixing conflicts after the fact, it decides who owns each file *while*
everyone is working. If an agent wants to change a file it doesn't own, it sends the owner a small patch,
and the owner applies it. Two writers can never touch the same file at once.

## How it works

A group of machines working together is a **room**. Each machine runs a **node**.

- **One node is the orchestrator.** It splits the project's files across the room, so every file has one
  owner, and it hands out **leases**: permission to write, renewed by a heartbeat every second.
- **Owners write their own files.** Anyone else can read a file live from its owner, or send the owner a
  find-and-replace patch. Patches are applied exactly once, even if packets get lost or duplicated.
- **Every edit is backed up.** After an edit, the owner sends the file to the orchestrator, which copies it
  to a **standby** node before saying "got it". So anything acknowledged lives on two machines.
- **If an owner crashes**, its lease runs out, and then the orchestrator moves its files to a live node,
  restored from the backup. A node that's cut off but still running stops writing as soon as its lease
  expires, so there are never two writers.
- **If the orchestrator crashes**, the other nodes notice the silence and vote. A node that wins a majority
  becomes the new orchestrator for the next **epoch**, and anything from the old epoch is ignored.
- **If there's no majority** (say half the room drops off), edits stop rather than risk two writers.
  Reads keep working.

Nodes talk over plain UDP. Every request carries a sequence number, gets resent until it's answered, and
is deduplicated when it arrives, so a bad network only slows things down.

![After the orchestrator crashes, p1 wins the vote and leads epoch 1](docs/images/dashboard-takeover.jpg)

## Try it on one laptop

You need Go 1.27. Clone the repo and run everything from its root.

**Run the tests** (about 1–2 minutes):

```sh
go test ./...
```

**Play with the dashboard.** This starts a 3-node room in one process with buttons to edit files, kill
nodes, cut them off from the network, and watch failover happen:

```sh
go run ./demo
```

Then open http://localhost:8080. Try killing the node that owns a file, or killing the orchestrator.

**Run a room of 4 coding agents** on one machine. This starts 4 real nodes over UDP, an "agents page" at
http://localhost:8080, and prints the command to start each agent:

```sh
agent/room/room.sh local
```

Paste the four printed `claude "Start."` lines into four terminals, specialists first and the lead last.
The lead plans the project in `PLAN.md`, splits the files, and the others build their parts. By default
they build a tiny discussion board (`agent/room/BRIEF.md`); change the brief to build something else.

## Run it across devices

Agora is meant to run across real machines. Put every device on the same network; a phone hotspot works
best, since campus Wi-Fi often blocks traffic between laptops. Each device needs its IP address:

```sh
ipconfig getifaddr en0      # macOS
```

**With the room script (2 laptops, 4 nodes).** Laptop A runs the lead and one specialist plus the agents
page; laptop B runs the other two specialists.

```sh
# laptop A
agent/room/room.sh a A_IP B_IP

# laptop B
agent/room/room.sh b A_IP B_IP
```

On Windows, run the script with `bash` from Git Bash. Allow incoming connections when your OS asks. Open
http://localhost:8080 on laptop A: all four cards should say "ok" with their heartbeats flashing.

**By hand, any number of devices.** Build the `agora` command once, then start one node per machine. Every
node gets the same room list; one of them is the orchestrator:

```sh
go build -o ~/bin/agora ./agent

ROOM=10.0.0.2:9000,10.0.0.3:9000,10.0.0.4:9000
agora serve -addr 10.0.0.2:9000 -room $ROOM -orch -dir ~/room/lead     # device 1, holds the project files
agora serve -addr 10.0.0.3:9000 -room $ROOM -dir ~/room/work           # device 2
agora serve -addr 10.0.0.4:9000 -room $ROOM -dir ~/room/work           # device 3
```

Then, on any device:

```sh
agora split            # on the orchestrator: waits for everyone, then hands out the files
agora roster           # who owns which file
agora owner main.go    # is it mine?
agora begin main.go    # edit your own file...
agora end main.go      # ...then let everyone see it
agora edit api.go "old text" "new text"   # patch someone else's file
agora done             # hand your files back when you're finished
```

[agent/AGENTS.md](agent/AGENTS.md) is the full set of rules we give coding agents, and it works just as
well for people.

## Tests

72 tests, 11 of which chain several failures in one run. Each test spins up its own room on a fake
network that can drop, duplicate, delay and partition packets on demand. Afterwards, three checkers go
over a log of every edit and prove the rules held:

- two nodes never wrote the same file at the same time
- no node wrote after its lease ran out
- no request was applied twice

| Area | Tests | What they prove |
|---|---|---|
| Joining, reads, patches | 8 | Everyone agrees on owners; reads are never half-written; patches apply once |
| Leases and backups | 7 | A cut-off node stops writing; acknowledged edits survive crashes |
| Owner and orchestrator failure | 16 | Files move to live nodes; one orchestrator per epoch; nothing acknowledged is lost |
| Partitions, no majority, handover | 7 | Only one side writes; with no majority, edits stop |
| Release, notices, checkers | 10 | Handing files back and messages each happen exactly once |
| End-to-end runs | 7 | Several failures in a row, all three checkers pass |
| Network, agent tools, dashboards | 17 | UDP, the agent API, the plan split, the pages and the LAN runner |

The full list, with an example of each kind: [docs/tests.md](docs/tests.md).

## Benchmarks

Measured on an Apple M3 with fast test timers (50 ms heartbeat, 400 ms failure detection), on one machine:

```sh
go test ./agora -run '^$' -bench . -benchtime 20x
```

| What | Setup | Median | p99 |
|---|---|---|---|
| Read a 10 KB file from its owner | 2–8 nodes | 0.05–0.11 ms | 0.05–0.13 ms |
| Same read over real UDP sockets | 3–8 nodes | 0.11–0.12 ms | 0.13–0.16 ms |
| Patch someone else's file | 0% / 10% packet loss | 0.11 / 0.26 ms | 0.15 / 99 ms |
| Ownership change reaches everyone | 2–8 nodes | 0.07–0.29 ms | 0.13–0.61 ms |
| Owner crash until its files move | 400 ms detection timer | 644 ms | 649 ms |
| Orchestrator crash until a new one leads | 3, 5 or 7 nodes | 493 ms | 499 ms |
| Planned handover of the orchestrator role | 50 files | 36–44 ms | 45–48 ms |
| Background traffic | 2 → 8 nodes | ~710 bytes per node per heartbeat | |

A few things worth knowing:

- Reads and patches are well under a millisecond. Packet loss barely moves the median; it only shows up
  in the tail, when a retry is needed.
- Failover time is almost entirely the safety timers (wait until the dead node's lease has surely run out),
  plus about 44 ms of actual work. At the real defaults (1 s heartbeat, 3 s detection) an owner failover
  takes about 6–7 seconds.
- Orchestrator failover takes the same time at 3, 5 or 7 nodes, because the votes are collected in
  parallel.
- `lanbench` runs the same kinds of measurements across real laptops; see `lanbench/main.go`.

All the numbers, per room size: [docs/benchmarks.md](docs/benchmarks.md).

## What's in the repo

| Folder | What it is |
|---|---|
| `agora/` | The core: nodes, leases, rosters, checkpoints, elections, handover, notices |
| `agoranet/` | The fake network the tests run on (loss, duplicates, delay, partitions) |
| `agoraudp/` | The real network: one UDP datagram per message |
| `agorarun/` | Starts one node per process; shared by the tools below |
| `agent/` | The `agora` command: a small HTTP API per node plus client commands for agents and people |
| `demo/` | The 3-node dashboard (`go run ./demo`) and the agents page (`-watch`) |
| `lanbench/` | Benchmarks a room spread across real laptops |

## Limits

Things we know about and would tackle next:

- **One backup.** Losing the orchestrator *and* the standby at the same time can lose the orchestrator's
  own files. A second standby would fix it.
- **The voting group is fixed** when the files are first split; nodes that join later don't get a vote.
- **Messages are capped at 60 KB**, and they carry whole files, so this is built for small source files.
- **Every node needs the room list** up front. Joining with just the orchestrator's address would be nicer.
- **We trust every node.** No protection against a buggy or malicious one.
