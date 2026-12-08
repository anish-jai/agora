# Agora tests

72 tests across 7 packages, 11 of them integration tests that chain several failures in one run.
Run them from the repo root:

```sh
go test ./...                                         # everything
go test -v -run TestPartitionedOwnerFenced ./agora    # one test
```

| # | Category | Tests | Proves |
|---|---|---|---|
| 1 | [Joining and splitting](#1-joining-and-splitting) | 3 | Every file gets exactly one owner and every node agrees, even with packet loss |
| 2 | [Reads](#2-reads) | 3 | Reads return whole files, never half-written ones |
| 3 | [Edit requests](#3-edit-requests) | 2 | Patches to others' files apply exactly once |
| 4 | [Leases and fencing](#4-leases-and-fencing) | 2 | A cut-off node stops writing before its files move |
| 5 | [Checkpoints](#5-checkpoints) | 5 | Acknowledged edits are on two machines and survive crashes |
| 6 | [Owner failure and restart](#6-owner-failure-and-restart) | 4 | A dead owner's files move to a live node with their contents |
| 7 | [Orchestrator takeover](#7-orchestrator-takeover) | 12 | One orchestrator per epoch, nothing acknowledged lost |
| 8 | [Partitions and lost majority](#8-partitions-and-lost-majority) | 4 | Only one side writes; with no majority, edits stop |
| 9 | [Planned handover](#9-planned-handover) | 3 | The role moves on purpose without interrupting edits |
| 10 | [Release and shared files](#10-release-and-shared-files) | 6 | Handing files back happens exactly once |
| 11 | [Notices](#11-notices) | 3 | Each notice reaches each inbox exactly once |
| 12 | [Safety checkers](#12-safety-checkers) | 1 | The checkers catch real violations |
| 13 | [Integration](#13-integration) | 7 | Chained failures in one run stay safe |
| 14 | [Network layers](#14-network-layers) | 8 | The fake network and real UDP behave as specified |
| 15 | [Agent demo and tools](#15-agent-demo-and-tools) | 9 | The agent API, plan split, agents page and LAN runner work |

## How the tests work

- **A test room.** Each test starts its own room inside the test process (`newTestRoom` in
  `agora/harness_test.go`): an orchestrator `o` and peers `p1`, `p2`, ..., each a real node with its own
  temp folder, on fast timers (50 ms heartbeat, 400 ms dead, 500 ms lease) so failures resolve in
  milliseconds instead of seconds.
- **A fake network** (`agoranet`). Tests can drop, duplicate and delay packets, partition nodes into groups
  that can't hear each other, and kill nodes, all on demand and repeatably, which real Wi-Fi isn't.
- **Safety checkers.** Every edit records who wrote which file and when in a shared write log. After the
  scenario, tests check the properties directly:
  - `CheckSingleWriter`: two nodes never wrote one file at the same time
  - `CheckFenced`: no node started a write after its lease ran out
  - `CheckExactlyOnce`: no request was applied twice

So a test doesn't just check the final file contents; it proves nothing unsafe happened at any point.

---

## 1. Joining and splitting

Nodes find the orchestrator and join, then the orchestrator splits the files so each file has exactly one
owner, and every node ends up with the same roster. **Why it matters:** everything else assumes all nodes
agree on who owns what; packet loss should only slow agreement down, never break it.

**Example: `TestJoinLossy`**

| | |
|---|---|
| Setup | A room of 5: the orchestrator and 4 peers |
| Fault | From the start, 20% of packets dropped, 10% duplicated, up to 10 ms of random delay |
| Steps | Every peer joins through the lossy network; the orchestrator splits the files |
| Checked | Every peer joined, every file has exactly one owner, and every node holds the same roster |

**Also in this category**
- `TestJoinClean`: join and split on a perfect network, the baseline.
- `TestCohortFixedAtFirstSplit`: every node records the members present at the first split as the voting group, and keeps it unchanged after one of them dies.

## 2. Reads

A read always asks the file's owner and must return a whole file, never one caught half-way through an
edit. Lost packets are retried; cached reads are allowed to be stale, on purpose. **Why it matters:** an
agent reading another agent's file mid-save must never see a broken half-file.

**Example: `TestReadNeverPartial`**

| | |
|---|---|
| Setup | A room of 2; `p1` owns a file |
| Fault | Heavy contention: `p1` rewrites the file 200 times while two readers read it nonstop, one remote (`o`) and one local (`p1` itself) |
| Steps | Each rewrite is `BeginEdit` → write the whole file → `EndEdit`; the readers never pause |
| Checked | Every read returned a complete version; the write log holds exactly 200 edits with a single writer |

**Also in this category**
- `TestRemoteReadLossy`: a remote read retries through packet loss and still returns the owner's latest contents.
- `TestReadCachedIsStale`: `ReadCached` returns the last fetched copy until the next live `Read` refreshes it, like an AFS cache.

## 3. Edit requests

A node changes a file it doesn't own by sending the owner a find-and-replace patch. **Why it matters:**
retries and duplicate packets are normal on a real network, so the owner must deduplicate, or a single
patch could be applied twice. A patch whose old text has gone must be declined, not applied blindly.

**Example: `TestEditExactlyOnceLossy`**

| | |
|---|---|
| Setup | A room of 4; the orchestrator owns a file with 12 marked slots, 4 for each peer |
| Fault | 20% drop, 30% duplicates, up to 10 ms delay |
| Steps | `p1`, `p2` and `p3` send their 4 patches each at the same time, each marking one of their own slots "done" |
| Checked | Every slot is marked exactly once in the final file; `CheckExactlyOnce` and `CheckSingleWriter` pass |

**Also in this category**
- `TestEditDeclinedAndTimeout`: a patch whose old text is missing is declined, a patch on your own file applies locally, and a patch to a dead owner times out.

## 4. Leases and fencing

A node may only write while it holds a lease, renewed by its heartbeats. **Why it matters:** this is the
core safety mechanism. A node cut off from the rest is still running and still trying to write; its lease
must run out before anyone else can take its files, so two nodes never write one file at once.

**Example: `TestPartitionedOwnerFenced`**

| | |
|---|---|
| Setup | A room of 3; `p2` owns a file and edits it once |
| Fault | `p2` is partitioned from `o` and `p1`, but keeps running and keeps trying to edit |
| Steps | `p2` edits in a loop until it's refused; meanwhile the file is reassigned and its new owner edits it 5 times |
| Checked | `p2` is refused with "lease expired" and stays refused; `p2`'s last write ended before the new owner's first; `CheckSingleWriter` and `CheckFenced` pass |

**Also in this category**
- `TestLeaseRenewsUnderLoss`: a healthy node keeps editing across many lease periods on a lossy network, so loss alone never fences a live node.

## 5. Checkpoints

After every edit, the owner sends the whole file to the orchestrator, which copies it to the standby before
acknowledging. **Why it matters:** an acknowledged edit then exists on two machines, so it survives the
owner crashing, or the orchestrator crashing.

**Example: `TestCheckpointMirroredBeforeAck`**

| | |
|---|---|
| Setup | A room of 3; `p2` owns a file; `p1` is the standby |
| Fault | The standby `p1` is partitioned away from `o` and `p2` |
| Steps | `p2` edits its file and ships a checkpoint; wait 3 heartbeats; then heal the partition |
| Checked | While the standby is cut off, `p2`'s checkpoint stays unacknowledged; after healing it's acknowledged and the standby holds the new contents |

**Also in this category**
- `TestCheckpointSurvivesOwnerCrash`: an owner edits twice and crashes; the new owner has the second edit.
- `TestCheckpointLossy`: the same with drops, duplicates and reordering, so the resend and dedup paths run.
- `TestOrchestratorFilesMirrored`: the orchestrator's own edits also reach the standby.
- `TestStandbyReplacedGetsFullCopy`: when the standby dies, the next one receives every saved copy.

## 6. Owner failure and restart

When an owner crashes, the orchestrator waits until its lease has surely ended, then moves its files to a
live node with their last saved contents. **Why it matters:** work continues without the dead node, and a
node that comes back can't overwrite what happened while it was gone.

**Example: `TestDeadPeerReassigned`**

| | |
|---|---|
| Setup | A room of 3; `p2` owns at least one file after the split |
| Fault | `p2` is killed |
| Steps | Wait until the orchestrator has marked `p2` dead and reassigned its files |
| Checked | Every file still has an owner, and it's a live node; each new owner has the right contents on disk; nobody lists `p2` as a member any more |

**Also in this category**
- `TestColdRestartRejoins`: a node removed from the room comes back as a fresh node and rejoins owning nothing.
- `TestRestartedMemberReassignedAtOnce`: a node that restarts before the dead timer runs has its files moved immediately, since its new boot number proves the old process is gone.
- `TestDroppedPeerRejoins`: a node cut off until it's dropped, then reconnected, starts over and joins again.

## 7. Orchestrator takeover

When the orchestrator dies, the remaining nodes elect a successor for the next epoch by majority vote.
**Why it matters:** the orchestrator is the one node everything depends on. Its replacement must be unique
(never two in one epoch), must build on the newest roster any node has, and must not lose any acknowledged
checkpoint.

**Example: `TestCompetingClaimsOneWinner`**

| | |
|---|---|
| Setup | A room of 5, split |
| Fault | 20% drop, 10% duplicates, up to 10 ms delay; then the orchestrator is killed |
| Steps | For 2 seconds, check every 5 ms who leads each epoch while the peers elect a successor |
| Checked | No epoch ever has two orchestrators, and some node ends up leading epoch 1 or later |

**Also in this category**
- `TestEpochStaleOrchestratorIgnored`: once a peer is in epoch 1, messages from the epoch 0 orchestrator are ignored.
- `TestPeerAdoptsHigherEpoch`: peers follow an orchestrator at a higher epoch and keep their leases.
- `TestTakeoverLowestIdWins`: after the orchestrator dies, the lowest peer leads epoch 1 and the room works under it.
- `TestTakeoverNextCandidateCovers`: the orchestrator and the first candidate both die, so the next one steps up.
- `TestGrantOncePerEpoch`: a peer given two claims for the same epoch grants only the first.
- `TestNoGrantWhileOrchestratorHeard`: a peer that can still hear the orchestrator refuses to vote for a successor, so one badly connected node can't depose a healthy orchestrator.
- `TestSuccessorAdoptsHighestRoster`: the winner missed a roster update, but adopts the newer one a voter reports.
- `TestSuccessorKeepsMirroredCheckpoints`: the orchestrator and an owner die together; the successor restores the owner's files from its mirror after the quiet period.
- `TestSuccessorGetsMirrorFromStandby`: a node other than the standby wins, and the standby hands it what it mirrored.
- `TestSplitAfterTakeoverKeepsEveryFile`: the successor splits again; every file stays in the roster with its last saved contents.
- `TestSnapshotAgreesAfterFailover`: after a takeover, every survivor's status snapshot tells the same story.

## 8. Partitions and lost majority

An orchestrator cut off with a minority must step down so only the majority side keeps writing. With no
majority anywhere, the room stops edits rather than risk two writers, while reads keep working. **Why it
matters:** this is the "split brain" case; choosing safety over availability is deliberate.

**Example: `TestNoMajorityDegraded`**

| | |
|---|---|
| Setup | A room of 5, split |
| Fault | 3 of the 5 nodes (`p2`, `p3`, `p4`) are killed, leaving 2: no majority |
| Steps | `o` and `p1` keep trying to edit their own files; then wait long enough that a reassignment or takeover would have happened if it were allowed |
| Checked | Both are refused with "lease expired"; nobody becomes orchestrator; the roster never changes; `o` and `p1` can still read each other's files |

**Also in this category**
- `TestOrchestratorFencedWithoutMajority`: the orchestrator is cut off with one peer; both stop writing while the majority side carries on under a successor.
- `TestOldOrchestratorReturnsBeforeReap`: the partition heals right after a takeover; the old orchestrator becomes a peer and keeps files nobody had reassigned yet.
- `TestOldOrchestratorRejoinsAsPeer`: it heals only after the old orchestrator was dropped; its files are with the successor and it starts over owning nothing.

## 9. Planned handover

The orchestrator can hand its role to a chosen node on purpose, for example before shutting its laptop.
The target still has to win the normal majority vote. **Why it matters:** it's more than 10× faster than a
crash takeover, since nobody waits for a failure timer, and peers' editing must carry on throughout.

**Example: `TestPlannedHandover`**

| | |
|---|---|
| Setup | A room of 3; the orchestrator edits one of its own files |
| Fault | None; the change is planned, while `p1` edits its own file every 5 ms throughout |
| Steps | `o.Handover("p2")`; wait until `p2` leads epoch 1; keep `p1` editing for one more lease period |
| Checked | `p2` leads epoch 1 and owns the old orchestrator's files with its last edit; `p1` was never refused an edit; `CheckSingleWriter` and `CheckFenced` pass |

**Also in this category**
- `TestHandoverTwoNodeRoom`: handover is the one way a 2-node room can change orchestrators, since it can't hold a crash election.
- `TestHandoverToDeadTargetTimesOut`: handing over to a node that just died gives up, and the orchestrator carries on.

## 10. Release and shared files

An owner hands files back to the orchestrator with `Release` (one file) or `Done` (all of them); after
that, anyone can patch them through the orchestrator. Shared files listed in the policy stay with the
orchestrator from the start. **Why it matters:** ownership must change hands exactly once, even when the
release message is resent or duplicated.

**Example: `TestReleaseLossyExactlyOnce`**

| | |
|---|---|
| Setup | A room of 3; `p2` owns a file |
| Fault | 20% drop, 20% duplicates, up to 10 ms delay |
| Steps | `p2` releases the file; wait until both `o` and `p2` agree the orchestrator owns it; then turn loss off and let resent releases keep arriving for 4 heartbeats |
| Checked | The roster version went up by exactly one (applied once despite duplicates); the orchestrator can edit the file; `CheckSingleWriter` passes |

**Also in this category**
- `TestReleaseHandsFileBack`: a released file ends up with the orchestrator, holding its final contents.
- `TestReleaseWhileEditingRefused`: a file can't be released mid-edit, or by a node that doesn't own it.
- `TestDoneReleasesEverything`: `Done` leaves a peer owning nothing, with every file intact at the orchestrator.
- `TestRequestSharedPatch`: `RequestShared` patches an orchestrator-owned file and is refused on a peer's file.
- `TestSplitKeepsSharedOnOrchestrator`: files marked shared stay with the orchestrator at the split.

## 11. Notices

Nodes can broadcast a message to everyone, or escalate it to the orchestrator only. The orchestrator also
sends system notices, for example when a node drops out. **Why it matters:** agents coordinate through
these, so each notice must land in every intended inbox exactly once, even with lost and duplicated packets.

**Example: `TestBroadcastReachesEveryoneOnce`**

| | |
|---|---|
| Setup | A room of 4, split |
| Fault | 20% drop, 20% duplicates, up to 10 ms delay |
| Steps | `p1` and `o` take turns sending 4 broadcasts; each node waits for them, then keeps reading its inbox for 4 more heartbeats while resends arrive |
| Checked | Every inbox holds exactly those 4 notices, each once |

**Also in this category**
- `TestEscalateReachesOnlyOrchestrator`: an escalation reaches the orchestrator and nobody else.
- `TestSystemNoticeAndRestartedSender`: the room is told when a peer dies; after it restarts, its first notice isn't mistaken for an old duplicate.

## 12. Safety checkers

The three checkers are what every other test relies on to prove safety, so they're tested too. **Why it
matters:** a checker that never fails would make every test pass for the wrong reason.

**Example: `TestWriteLogCheckers`**

| | |
|---|---|
| Setup | Hand-built write logs, no room |
| Fault | Each bad log contains one violation: overlapping writers, a write after a lease ran out, or a request applied twice |
| Steps | Run each checker on a good log and on its bad log |
| Checked | Each checker passes the good log and catches its violation |

## 13. Integration

These chain several failures in one run, the way they'd happen for real, and finish by running all three
safety checkers over the whole history. **Why it matters:** bugs often hide in the interaction between
recovery paths, such as a takeover that happens while an owner is also being reassigned.

**Example: `TestIntegrationOrchestratorPartition`**

| | |
|---|---|
| Setup | A room of 5, split |
| Fault | The orchestrator `o` and `p1` are partitioned from the other 3, and both sides keep writing |
| Steps | `o` and `p1` edit until they're fenced; the majority side elects `p2`, takes over `o`'s and `p1`'s files and edits them 3 times each; then the partition heals |
| Checked | `p2` stays orchestrator after healing; `o` and `p1` rejoin owning nothing; every node agrees on the roster; all three safety checkers pass over the whole run |

**Also in this category**
- `TestIntegrationSprintCheck`: an owner killed mid-edit, an owner partitioned while both sides write, and the orchestrator killed mid-lease, all in one room.
- `TestIntegrationFailoverUnderLoss`: an owner dies and then the orchestrator dies on a lossy network while others keep editing; then a file is released and patched through the new orchestrator.
- `TestIntegrationThreeNodeDemoPath`: the three-laptop demo script: edits, a release, an owner crash and return, an orchestrator crash and return, an isolated peer, and a room with no majority.
- `TestIntegrationHandoverThenCrash`: a planned handover, then the new orchestrator crashes together with an owner: two epochs, one orchestrator each, nothing acknowledged lost.
- `TestIntegrationUDPRoom`: a room of 3 on real UDP sockets: split, reads, edits, a patch and a release, then the orchestrator dies and a successor takes over.
- `TestIntegrationNoticesAcrossTakeover`: notices sent before and after the orchestrator dies each land in every live inbox once, along with the successor's announcement.

## 14. Network layers

The fake network all the other tests run on, and the real UDP transport the demo runs on, are tested on
their own. **Why it matters:** if the fake network didn't really drop or partition, every fault test above
would be testing nothing.

**Example: `TestPartition`** (`agoranet`)

| | |
|---|---|
| Setup | A fake network with three endpoints `a`, `b`, `c` |
| Fault | A partition: `{a, b}` and `{c}` |
| Steps | `a` sends to `c`, `a` sends to `b`, the partition heals, `a` sends to `c` again |
| Checked | The message across the partition is lost; the one inside the group arrives; after healing, `c` receives |

**Also in this category**
- `TestDropAll` (`agoranet`): a 100% drop rate delivers nothing.
- `TestKillDropsInFlight` (`agoranet`): packets still in flight when their receiver dies are lost, and reviving restores the link.
- `TestDuplicateAndDelay` (`agoranet`): 100% duplicates deliver every packet twice, even with delay on.
- `TestBytesSent` (`agoranet`): the byte counter covers every send and every broadcast copy, lost or not; the bandwidth benchmark relies on it.
- `TestUDPSendAndBroadcast` (`agoraudp`): real sockets send between two endpoints and broadcast to two peers.
- `TestUDPSizeLimit` (`agoraudp`): the largest allowed message (60 KB) gets through; one byte more is dropped and counted.
- `TestUDPCloseEndsRecv` (`agoraudp`): closing an endpoint closes its packet channel, so the node shuts down cleanly.

## 15. Agent demo and tools

The layer the agent demo runs on: starting real nodes, the HTTP API coding agents use, the `PLAN.md`
split, the agents page, and the cross-laptop benchmark runner. **Why it matters:** this is what runs on
stage, on real sockets, with real processes.

**Example: `TestIntegrationPlannedRoom`** (`agent`)

| | |
|---|---|
| Setup | 4 real nodes on UDP, each with the agent API; the lead's folder has the project files and a `PLAN.md` assigning them |
| Fault | A late node, a mid-run re-split, a dead specialist, then a dead lead |
| Steps | Split with 3 of 4 nodes up, then start the 4th; begin an edit and re-split for a new file; kill the frontend node; restart it, then kill the lead |
| Checked | The first split waits for the 4th node; ownership follows `PLAN.md`; the re-split moves nobody's files and the open edit still ends cleanly; the dead node's files go to the lead; the standby takes over and still splits by the plan |

**Also in this category**
- `TestParseRoom` (`agorarun`): room lists like `10.0.0.2:9000-9002` expand, resolve to IPs and come back sorted.
- `TestParamFlags` (`agorarun`): the timer flags fill in the right values and leave the rest at their defaults.
- `TestStartSplitsOverUDP` (`agorarun`): a 3-node room on localhost UDP gives every file an owner.
- `TestIntegrationAgentAPI` (`agent`): a 3-node room driven only through the HTTP API: reads, edits, patches, a declined patch, release and broadcast, with the right status codes.
- `TestPlanSplit` (`agent`): `PLAN.md` picks owners by folder and pattern, unmatched files stay shared, agent files are never split, and a dead node's files go to the orchestrator.
- `TestIntegrationDemoScript` (`demo`): the presentation's dashboard script, start to finish.
- `TestWatchFollowsAgentNodes` (`demo`): the agents page names owners, shows edit locks and heartbeats, and logs files changing hands, agent actions and a node going down.
- `TestIntegrationTwoLaptops` (`lanbench`): a 6-node room run as two halves, one driving with a kill, and every measurement comes out sane.
