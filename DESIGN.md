# mini-borg design

## Goal

A fault-tolerant cluster scheduler in Go. Users submit jobs, the control plane places them on worker machines, enforces CPU and memory limits, and reschedules work when a machine dies.

## Components

| Component | Responsibility |
|---|---|
| `mbctl` | CLI to submit, list, inspect and stop jobs |
| `mbnode`, the control plane (3 or 5 replicas) | Stores cluster state through Raft; the leader schedules |
| `mbworker`, the worker agent | Sends heartbeats, runs and monitors tasks |
| `raftctl` | Inspects the Raft layer |

All RPCs use gRPC with Protocol Buffers.

## Raft

Implemented from scratch following the Raft paper: leader election, log replication, persistence and snapshots. No Raft libraries. The transport, clock and storage sit behind interfaces so tests can drop, delay and reorder messages deterministically.

The implementation has three layers:

| Layer | Package | Role |
|---|---|---|
| Core | `internal/raft` | Pure state machine. Inputs: Tick, Step, Propose. Outputs: state to persist, messages to send, entries to apply |
| Driver | `internal/node` | Persists, sends and applies the outputs in that order through the Storage, Transport and Clock interfaces |
| I/O | `internal/wal`, `internal/transport` | Write-ahead log with checksums and fsync; gRPC streams |

The core sees time only as ticks. The simulator in `internal/sim` runs the core, the driver and the write-ahead log unchanged, and replaces only the network, the disk and the clock.

Extensions to the basic algorithm: pre-vote, check-quorum, fast conflict backtracking, and a no-op entry at the start of each term.

### Snapshots

After every 10,000 applied entries (`mbnode -snapshot-every`) a node serialises its state machine and replaces its log file by a new one that holds the snapshot. The new file is written and synced under another name and then renamed, so a crash leaves either the old log or the new one. The latest tenth of the interval stays in memory, so that a follower that is slightly behind can be served from the log.

A follower that needs entries the leader no longer has gets the whole snapshot in one message. It is sent again only after 20 unanswered heartbeats, because it can be large. The node does nothing else while it takes a snapshot, and one message must hold it (256 MiB at most). Both are acceptable because the state is small: finished jobs and idle sessions are evicted.

## Cluster state

`internal/cluster` is the state machine on top of the log: jobs, tasks, workers and client sessions. Applying a command depends only on the state and the command, so all replicas stay equal.

A proposal is a request, not a fact. The leader that made it may be out of date when it commits, so every command is checked again when it is applied. A placement takes effect only if the task still waits, the worker incarnation is still alive and the resources are still free. Correctness therefore does not depend on there being only one leader.

| Token | Source | Purpose |
|---|---|---|
| Task epoch | Incremented by each assignment | Tells reports about an old assignment from the current one |
| Worker incarnation | Log index of the registration | Identifies one life of a worker; everything placed on an earlier one is gone |
| Lease | The worker's clock when it sent a report, committed with `Renew` | Allows a worker to run tasks that must die when it is cut off |
| State version | Log index of the latest command | Lets a worker ignore answers from deposed leaders |
| Session and sequence number | Log index of the session, counter of the client | Makes repeated requests harmless |

## Scheduling

`internal/scheduler` filters workers that have enough free CPU and memory, then scores them: best fit by default, spread as an option per job. Tasks are considered in the order of submission. One that fits nowhere is skipped and does not block others. Placement decisions go through the Raft log before a worker is told to start anything.

`internal/controller` runs on the leader. It plans, records what workers report, and declares silent workers lost. Heartbeats themselves are not replicated; only their consequences are. A new leader gives every worker a full timeout.

## Workers

`internal/agent` keeps a stream to the leader. The worker sends complete reports, and the leader answers with the complete list of assignments. Nothing is a delta, so lost, repeated and reordered messages do no harm. The agent follows three rules:

1. It obeys only assignments for its own incarnation.
2. It ignores assignments with a lower version than one it has seen.
3. It registers only while nothing runs.

## Failure handling

A worker that misses heartbeats for 3 seconds is declared lost and its tasks are rescheduled. A partitioned worker may still be running them. When it reconnects it learns that its incarnation is over, stops everything, and registers again. Its late reports carry an old epoch and are ignored.

Resources of a task are released only when its worker reports that all its processes are gone, or when the worker is lost. So a worker never runs more than it offered, even while tasks are being stopped.

### Tasks that must not run twice

By default a replacement starts as soon as the worker is declared lost, so a task may run twice until the old worker is back. `mbctl submit -kill-when-disconnected 10s` trades availability for exclusion: a worker that is cut off kills the task, and the task is not placed again before the old process must be dead.

The permission to run such a task is a lease:

1. Each report carries the time at which the worker sent it, on the worker's own clock.
2. The leader commits these times (`Renew`). A renewal is applied only while the worker's incarnation is valid, and only then does the worker hear of it.
3. The task may run until the timeout has passed since the latest committed time. A watchdog, which is a separate process for each such task, kills its cgroup at that moment, or at once if the agent dies.

When the worker is declared lost, the task becomes `unreachable` instead of pending. Any renewal that the worker can have heard of comes before the loss in the log, so the report behind it was sent before the loss was committed. The lease therefore ends within one timeout of that commit, whoever led and however late messages arrived. A leader that sees the loss waits `timeout × 1.01 + 2 s` on its own clock and then commits that the task is dead. If the worker comes back first and registers, that proves the same, because it registers only when nothing runs.

This is safe under three assumptions, and only under these:

| Assumption | If it fails |
|---|---|
| Over the same time, two clocks differ by at most 1%. They may show different times | The leader may stop waiting too early |
| All processes of the task are gone 2 s after the deadline at the latest. In particular, the machine does not sleep past the deadline and is not paused, as a virtual machine can be | When it goes on, the task runs until the watchdog has killed it. After sleep that takes a moment, since the deadline uses `CLOCK_BOOTTIME`. After a pause that the machine's own clock does not notice, it can take the rest of the timeout |
| The agent and the watchdog are not both killed while the task lives on | The task runs until an agent starts on that machine again |

The price:

- **The control plane becomes a dependency of the running task.** Without a majority nothing can be renewed, so an outage longer than the timeout kills all of these tasks, healthy as they are. Other tasks do not notice such an outage.
- **Recovery takes longer** by the wait above, and by up to one more wait if the leader changes meanwhile, since the new one starts it again.
- **It costs log entries**, one for all workers together about as often as heartbeats arrive, but only while such tasks exist, and one small process for each task.

A short timeout makes recovery faster and needless kills more likely. It must cover a leader change and a few lost heartbeats; at least 5 s is sensible with the defaults, and 1 s is the minimum. A kill for this reason counts as lost, not as failed, and uses up no retries. Workers without cgroups never get such tasks.

### Agent crashes

If an agent crashes, its processes keep running. The next agent on the same directory kills them before it registers. It finds them by the path of their cgroup, which is recorded in the directory.

## Client requests

Submit and stop carry a session and a sequence number. The state machine remembers the latest answer of each session, so a client can repeat a request on any node until it is answered. Sessions that have not been used for longest are evicted at 4,096. A request from an evicted session fails instead of being applied again.

## Isolation

Tasks are Linux processes limited with cgroups v2. Each execution has its own cgroup:

| Setting | Effect |
|---|---|
| `cpu.max` | At most the requested CPU time in every 100 ms. The task is slowed down, not killed. The kernel's minimum is 0.01 cores |
| `memory.max`, `memory.swap.max` = 0 | A task that needs more memory than it asked for is killed |
| `memory.oom.group` | The kernel then kills the whole task and not only one of its processes. The exit reason says so |

The process is created inside the cgroup, so it is limited from its first instruction. Its children are in the same cgroup, whatever sessions or process groups they create, so stopping a task reaches all of them. A task that wants to escape can do so, because it runs as the same user as the worker; the limits protect against mistakes and not against malice.

The worker needs a cgroup that is delegated to it, for example from `systemd-run --user --scope -p Delegate=yes`, and no root rights. Without one it refuses to start, unless `-isolation none` says that limits need not hold.

Development on macOS or Windows runs workers inside a Linux VM.

## Milestones

| Dates | Done when |
|---|---|
| Dec 23-29 (done) | Raft elects a leader and replicates a log under fault tests |
| Dec 30-Jan 5 (done) | Jobs run on workers and survive a worker or leader death |
| Jan 6-11 (done) | Snapshots, cgroup limits, benchmarks, README |

## Measurements to publish

Leader failover time, task recovery time after a worker dies, jobs placed per second, and the number of randomized fault-test runs passed. `make bench` and `make sweep` produce them; the results are in the README.

## Out of scope

Container images, networking between tasks, authentication, multi-tenancy.

## Changes from the original design

- **Check-quorum was added.** It was not planned. Pre-vote makes followers refuse elections while they hear a leader, so a leader that can send but not receive would block the cluster forever: it commits nothing, yet nobody can replace it. A leader now steps down when a majority has been silent for one election timeout.
- **Raft messages use one-way streams, not request/response RPCs.** The core treats every message as independent, so a reply is just another message. This keeps the core free of pending calls and lets the simulator lose requests and replies separately.
- **`raftctl` was added** to inspect the Raft layer independently of jobs.
- **Workers have incarnations in addition to task epochs.** Epochs alone protect the recorded state, but not the machine: a returning worker could be given new tasks while old ones still use its resources. Requiring a new registration, which happens only when nothing runs, closes that gap.
- **Snapshots are sent as one message** and not in chunks as in the paper, because the state is bounded.
- **A partitioned worker does not stop its tasks by itself, unless the job asks for it.** Until it reconnects, a task may run twice, once under each epoch, but only the newer one is accepted. Stopping needs clocks to be trusted and kills tasks whenever the control plane is down, so it is an option per job and not the default.
