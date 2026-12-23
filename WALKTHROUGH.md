# Walkthrough

How the Raft layer works, why it is built this way, and what went wrong on the way.

- [Life of a write](#life-of-a-write)
- [Design decisions](#design-decisions)
- [Does the test harness work?](#does-the-test-harness-work)
- [Bugs that really happened](#bugs-that-really-happened)
- [Known limits](#known-limits)

## Life of a write

1. A client calls `Propose` on the leader. `internal/server/server.go` passes it
   to `Node.Propose` in `internal/node/node.go`, which hands it to the event loop.
2. `Raft.Propose` appends an entry to the in-memory log and creates one
   `MsgAppend` per follower. No I/O has happened yet.
3. `Replica.Flush` in `internal/node/replica.go` takes the outputs as a `Ready`,
   fsyncs the entry through `internal/wal/wal.go`, and only then sends the messages.
4. Each follower runs the consistency check (`handleAppend` in
   `internal/raft/replication.go`), appends, fsyncs, and only then acknowledges.
5. `maybeCommit` on the leader sees the entry durable on a majority and in its own
   term, and advances the commit index.
6. The next `Ready` carries the entry in `Committed`. `Replica.apply` runs the
   state machine and answers the client.
7. Followers learn the new commit index from the next append or heartbeat.

## Design decisions

| Decision | Rejected alternative | Why |
|---|---|---|
| The core is a pure state machine that returns a `Ready` | Goroutines, locks and RPC calls inside Raft, as in many course projects | Every interleaving becomes a sequence of function calls, so it can be replayed from a seed. There is no lock ordering to get wrong. The cost is that callers must respect the `Ready` contract; the core panics if they give input before `Advance` |
| The driver is split into a synchronous `Replica` and a concurrent `Node` | One concurrent driver, with a second one written for the simulator | The order persist, send, apply is itself a safety rule. The simulator has to run the production version of it, not a copy |
| The simulator runs the real write-ahead log on a simulated disk | An in-memory storage mock | A mock would hide recovery bugs. Here a crash can cut a frame at any byte or leave a hole of zeros, and the real recovery code has to cope |
| The leader persists before it sends | Sending to followers in parallel with the local fsync (Raft thesis, section 10.2.1) | The parallel version saves up to one fsync of latency, but every message then needs its own argument about what it may depend on. The core already counts the leader's copy only once it is durable, so the optimisation can be added in the driver later |
| Pre-vote together with check-quorum | Pre-vote alone | Pre-vote alone can block the cluster forever under a one-way partition |
| Conflict hint with term and first index | Moving back one entry per rejection; binary search | One round trip per conflicting term instead of per entry, with one extra field in the response |
| Per-follower probe and stream modes | Always waiting for an acknowledgement; always streaming | Waiting limits throughput to one batch per round trip. Always streaming to a follower with a different log makes every message in flight trigger its own rejection and resend |
| One `Save` is one checksummed, fsynced frame | A checksum per record | A crash can then damage only the last frame. Recovery can tell a torn write, which is safe to drop, from corruption, which is not |
| Refuse to start on corruption | Truncate at the first bad record | Truncating could forget a vote or an acknowledged entry. Losing one node is safe; a node that lies about its past is not |
| Reads go through the log | Leader leases or ReadIndex | Correct without any assumption about clocks. Slower, but nothing needs fast reads yet |
| One flat `Message` struct | One Go type per RPC | Transport, traces and simulator handle one value type. The cost is that some fields are unused for some types, which `internal/raft/types.go` documents |

## Does the test harness work?

A passing sweep means little unless the harness can fail. `make mutation` applies
each patch in `test/mutations` to a temporary copy, so the working tree is never
broken, and requires at least one test to fail.

Results with 3,000 seeds per mutation. The sweep stops after three failing seeds.

| Rule removed | Targeted test that fails | Simulator |
|---|---|---|
| 01 Commit only entries of the current term | `TestFigure8` | Leader completeness, seed 2324 (1 of 3,000 seeds) |
| 02 Persist the vote | `TestVoteOncePerTermAcrossRestart` | Election safety, e.g. seed 374 |
| 03 Log consistency check | `TestDivergentLogs`, `TestFigure8` and 2 more | Log matching, e.g. seed 1 |
| 04 Persist before send | `TestFlushPersistsBeforeSending` and 1 more | Election safety, e.g. seed 135 |
| 05 fsync | `TestRecoversFromTornWriteAtEveryByte` and 4 more | Election safety, e.g. seed 2 |
| 06 Vote only for up-to-date logs | `TestVoteRequiresUpToDateLog` | Leader completeness, e.g. seed 4 |
| 07 Follower commit bound | `TestFollowerCommitsOnlyMatchedPrefix` | Not found |
| 08 Truncate only at a conflict | `TestDelayedAppendDoesNotTruncate` and 1 more | Leader completeness, e.g. seed 22 |
| 09 Check-quorum | `TestOneWayPartitionRecovers` and 1 more | Not found |

The seeds are valid for the simulator at commit `16a6d18`. Rule 01 shows why targeted
tests matter: Figure 8 needs such a specific sequence of crashes that random search
found it once in 3,000 runs, which is more than CI runs per push.


Rules 07 and 09 are caught by targeted tests only. For the commit bound, the
backtracking hint usually lands exactly at the point of divergence, so a stale
suffix is cut off before it could be committed. For check-quorum, the damage is
lost availability during a fault, and the simulator demands progress only after
faults stop.

On the unmodified code, 10,000 seeds pass. They included 60,854 elected leaders,
149,633 crashes (114,982 in the middle of I/O and 791 during recovery), 131,628
partitions (65,680 of them one-way) and 425,572 committed entries.

## Bugs that really happened

The simulator has found no bug in the Raft core so far. That could mean that the
core is right or that the harness is weak, which is why the mutation results above
matter. These are the problems that did occur. All were in the tests, and the
first one is the most instructive. The seeds belong to simulator versions from
before its first commit, so they do not reproduce today.

### The Figure 8 test passed with the commit rule removed

- **Seed:** none; found by the first mutation run.
- **Symptom:** with the current-term check deleted from `maybeCommit`,
  `TestFigure8` and 1,000 simulator seeds still passed.
- **Cause:** in the scripted scenario S2 already held the old entry, and the only
  message to S2 that could have been acknowledged was being dropped. S1 therefore
  never counted a majority, and there was no unsafe commit to prevent.
- **Fix:** S2 now receives the old entry during the test, and the test fails if S1
  has not seen both acknowledgements. The simulator now also crashes nodes right
  after they are elected or grant a vote (`ElectionCrash` in
  `internal/sim/world.go`), because random timing almost never hit those moments.
- **Lesson:** a test for a rule needs proof that it reaches the situation in which
  the rule matters.

### A linearizability violation that was not one

- **Seed:** 4200 of the first 10,000-seed sweep.
- **Symptom:** `history of 23 operations is not linearizable`, while all Raft
  invariants held.
- **Cause:** a `put` was still in flight when the run ended, so it was never
  recorded. Another client had already read the value it wrote, and the checker saw
  a value from nowhere.
- **Fix:** operations are recorded when they are invoked, not when they finish
  (`internal/sim/client.go`).

### The linearizability check did not terminate

- **Seed:** 4127 of the same sweep reached the one-minute limit with 29 operations.
  After crashes became more frequent, a 1,000-seed sweep hung for two minutes.
- **Symptom:** a stack dump showed one goroutine searching inside porcupine.
- **Cause:** an operation that timed out may take effect at any later time, so it
  was treated as concurrent with everything after it. The search is exponential in
  the number of such operations.
- **Fix:** once the cluster has converged, the replicas show whether each of these
  operations was applied and when. One that was never applied is left out; for the
  others the first application is an upper bound. This makes the check stricter. It
  also led to a new check: an operation that was reported as having no effect must
  never have been applied.

## Known limits

- The log is kept in memory in full and the file grows forever. Snapshots are
  planned for milestone 3.
- Cluster membership is fixed.
- A client that gets no answer cannot retry safely, because commands are not
  deduplicated.
- If the last frame of the write-ahead log was durable and is damaged later, it
  looks like a torn write and is dropped.
- A node trusts its peers. Connections have no authentication or encryption.
- The simulator does not cover the `Node` event loop, gRPC, or real file systems.
  Those have ordinary tests under the race detector, in particular
  `TestClusterSurvivesLeaderLoss` in `internal/server/server_test.go`.
- Random testing finds bugs but does not prove their absence.
