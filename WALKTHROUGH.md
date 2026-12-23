# Walkthrough

How the system works, why it is built this way, and what went wrong on the way.

- [Life of a write](#life-of-a-write)
- [Life of a job](#life-of-a-job)
- [Design decisions](#design-decisions)
- [Does the test harness work?](#does-the-test-harness-work)
- [Bugs that really happened](#bugs-that-really-happened)
- [Known limits](#known-limits)

## Life of a write

1. A request reaches the leader. `replicate` in `internal/server/server.go` passes a
   command to `Node.Propose` in `internal/node/node.go`, which hands it to the event
   loop.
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

## Life of a job

1. `mbctl submit` opens a session and sends the job with a sequence number. If the
   leader changes before the answer arrives, the client repeats the same request.
2. The job is a command in the log. `submit` in `internal/cluster/state.go` creates
   its tasks as pending on every replica.
3. The leader's controller notices the change and calls `scheduler.Plan`. The plan is
   proposed as another command.
4. When it commits, `place` checks each placement against the state as it is now, and
   raises the task's epoch. A placement that no longer fits is dropped, and the task
   is planned again.
5. `Connect` in `internal/server/worker.go` sees the new state and sends the worker its
   complete list of assignments with the state's version.
6. `Agent.Handle` in `internal/agent/agent.go` starts what is new. The executor runs
   the command in its own process group.
7. The worker reports that the task runs, and later how it ended. The controller
   proposes only what is news. `report` in `state.go` accepts it if the epoch is
   current, and releases the resources.

If the worker goes silent, the controller proposes that its incarnation is lost, and
the tasks go back to step 3.

## Design decisions

Raft and storage:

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
| The snapshot lives in the log file, which is replaced as a whole | A snapshot file next to a log file | With two files a crash can leave any combination of old and new, and recovery has to tell which pairs belong together. With one file there are two outcomes. The cost is that the entries after the snapshot are written once more |
| Snapshots are taken synchronously and sent as one message | A copy-on-write state and chunked transfer, as in the paper | The state is bounded and small. Chunks need their own retries, reassembly and cleanup |
| Reads go through the log | Leader leases or ReadIndex | Correct without any assumption about clocks. Slower, but nothing needs fast reads yet |
| One flat `Message` struct | One Go type per RPC | Transport, traces and simulator handle one value type. The cost is that some fields are unused for some types, which `internal/raft/types.go` documents |

Scheduler and workers:

| Decision | Rejected alternative | Why |
|---|---|---|
| Commands are checked when they are applied | Trusting the leader's plan | Two nodes can believe that they lead, and an old leader's plan can commit after a newer one. The check at apply is the only place where all replicas see the same state |
| Workers get complete assignment lists with a version | Start and stop messages | A lost or repeated "start" needs its own recovery. A complete list can be lost, repeated or reordered, and the newest one is always enough |
| Heartbeats stay out of the log | Replicating every heartbeat | They would dominate the log with facts that are worthless a second later. Only "worker lost" matters, and that is a command. The cost is that a new leader must wait a full timeout before it can judge anyone |
| A worker has an incarnation and registers only when it runs nothing | Task epochs only | Epochs keep old results out of the state, but the machine could still be running old tasks when new ones arrive. Now a registration proves that the machine is empty |
| The worker's report says when resources are free | Freeing them when the stop is requested | A process that ignores SIGTERM keeps its memory for as long as it lives |
| Tokens such as sessions and incarnations are log indexes | Random numbers, or counters kept by clients | They are unique without coordination and ordered in time, and a deposed leader cannot hand them out |
| Agent and controller are synchronous, with thin concurrent shells | One concurrent implementation of each | The same argument as for `Replica`: the simulator runs the code that makes the decisions |
| Tasks are killed when their agent restarts | Adopting running processes | A process that is not a child cannot be waited for in the usual way, so its exit code would be lost. Restarting is simpler, and tasks have to survive it anyway |
| A worker without a delegated cgroup refuses to start | Falling back to no limits with a warning | The scheduler counts on the limits. One task without them can take memory that was promised to others, and nobody reads warnings |

## Does the test harness work?

A passing sweep means little unless the harness can fail. `make mutation` applies
each patch in `test/mutations` to a temporary copy, so the working tree is never
broken, and requires at least one test to fail.

Results with 3,000 seeds per mutation. The sweep stops after three failing seeds.

Raft (`test/mutations/raft`):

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

Scheduler and workers (`test/mutations/cluster`):

| Rule removed | Targeted test that fails | Simulator |
|---|---|---|
| 01 Check capacity when a placement is applied | `TestPlaceChecksCapacityWhenApplied` and 1 more | Overcommit in the state, e.g. seed 90 |
| 02 Match a report's epoch | `TestStaleReportsAreIgnored` and 1 more | Result does not match the process, e.g. seed 1 |
| 03 Deduplicate requests | `TestSessionsApplyOnce` and 1 more | One submission, two jobs, e.g. seed 1 |
| 04 Refuse overtaken requests | `TestSessionsApplyOnce` | One submission, two jobs, e.g. seed 191 |
| 05 Place only on live incarnations | `TestPlaceIgnoresPlacedTasksAndGoneWorkers` | Task on a lost worker, e.g. seed 50 |
| 06 Hold resources until the process has ended | `TestStopKeepsResourcesUntilExit` | Overcommit on the machine, e.g. seed 9 |
| 07 Ignore older versions | `TestIgnoresOldVersions` | An epoch is started twice, e.g. seed 12 |
| 08 Register only while nothing runs | `TestFencedAgentStopsEverythingBeforeRegistering` | Overcommit on the machine, e.g. seed 15 |
| 09 Remember exits until they are recorded | `TestRunsAndReports` and 2 more | An epoch is started twice, e.g. seed 1 |
| 10 Give up on silent workers | `TestDeclaresSilentWorkerLost` and 2 more | Tasks never run, e.g. seed 3 |


Limits (`test/mutations/executor`, run against real processes, without the simulator):

| Rule removed | Test that fails |
|---|---|
| 01 Limit CPU time | `TestCPULimit` |
| 02 Limit memory | `TestMemoryLimit` |
| 03 End the whole task when memory runs out | `TestMemoryLimit` |
| 04 Kill the cgroup of a crashed worker | `TestLeftoverCgroupIsDestroyed` |

The seeds are valid for the simulator at commit `e18953a`. Raft rule 01 shows why
targeted tests matter: Figure 8 needs such a specific sequence of crashes that random
search found it once in 3,000 runs, which is more than CI runs per push.

Raft rules 07 and 09 are caught by targeted tests only. For the commit bound, the
backtracking hint usually lands exactly at the point of divergence, so a stale
suffix is cut off before it could be committed. For check-quorum, the damage is
lost availability during a fault, and the simulator demands progress only after
faults stop.

Scheduler rule 10 was at first caught only by a targeted test, because every simulated
worker came back sooner or later. Now one machine may stay dead for good.

On the unmodified code, 10,000 seeds of each workload pass. The Raft workload included 60,854 elected leaders,
149,633 crashes (114,982 in the middle of I/O and 791 during recovery), 131,628
partitions (65,680 of them one-way) and 425,572 committed entries.

## Bugs that really happened

The simulator has found no bug in the Raft core so far. That could mean that the
core is right or that the harness is weak, which is why the mutation results above
matter. These are the problems that did occur. Most were in the tests, and the first
one is the most instructive. The first three belong to simulator versions from before
its first commit, so their seeds do not reproduce today.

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

### A restarted worker could refuse to start

- **Seed:** none; a test failed now and then once the tests ran in parallel.
- **Symptom:** `executor: ... is in use by another worker`, although the earlier
  executor had released its lock.
- **Cause:** a `flock` belongs to the open file, which a forked child shares until it
  executes its program. If a task is being started at the moment when the agent dies
  or closes the lock, the lock outlives it for an instant.
- **Fix:** `acquire` in `internal/executor/executor.go` retries for half a second.

### The simulator forbade something harmless

- **Seed:** 1766 of the cluster workload, at commit `e18953a`.
- **Symptom:** `2.0 runs as epoch 1 on w3 and as epoch 2 on w1, both in good standing`.
- **Cause:** w3 had already been declared lost. It then heard from a node that lagged
  behind and started the task that this node still listed. The check looked only at the
  standing of the worker with the older process, not of the one starting a new one.
- **Fix:** the check now looks at both. The behaviour itself is safe: w3 is fenced as
  soon as it hears from an up-to-date node, and nothing it reports is accepted.
- **Lesson:** a lost worker may not only keep running stale tasks but also start them.
  The design must not assume otherwise, and it does not.

## Known limits

- A node takes no part in anything while it writes a snapshot, and a snapshot must fit
  into one message of 256 MiB.
- Cluster membership is fixed.
- A partitioned worker keeps running its tasks, so a task can run twice at the same
  time. Only the newer run is accepted. Tasks with outside effects must tolerate this.
- A task that is always overtaken by smaller ones can wait forever; there are no
  priorities and no reservations.
- The control plane trusts workers. A worker that reports wrong results is believed.
- With `-isolation none`, limits are not enforced, and a task that moves a child into a
  new session can leave it behind.
- Only CPU time and memory are limited. A task can still fill the disk, create
  processes without end, or read the files of other tasks.
- If the last frame of the write-ahead log was durable and is damaged later, it
  looks like a torn write and is dropped.
- A node trusts its peers. Connections have no authentication or encryption.
- The simulator does not cover the `Node` event loop, gRPC, real file systems, or real
  processes. Those have ordinary tests under the race detector, in particular
  `internal/server/server_test.go`, which runs whole clusters in one process.
- Random testing finds bugs but does not prove their absence.
