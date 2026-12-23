# mini-borg

Fault-tolerant cluster scheduler in Go with a from-scratch Raft implementation.

Submit a job, and it runs on some worker within its CPU and memory limits. Kill a worker
or the leading control plane node, and it keeps running or runs again elsewhere.
Everything between the API and the disk is in this repository; the only libraries that
the binaries use directly are gRPC, Protocol Buffers and `golang.org/x/sys`.

[DESIGN.md](DESIGN.md) has the plan, [WALKTHROUGH.md](WALKTHROUGH.md) the reasons and
the bugs that were found.

## Architecture

```mermaid
flowchart LR
  ctl[mbctl] -->|submit, stop, list| api

  subgraph leader[mbnode, leader]
    api[gRPC API] --> raft
    controller[controller and scheduler] -->|place, lost, report| raft[Raft]
    raft -->|committed commands| state[(cluster state)]
    state --> controller
    raft --- wal[(log and snapshot)]
  end

  raft <-->|replicate| f1[mbnode, follower]
  raft <-->|replicate| f2[mbnode, follower]

  state -->|assignments| w1
  state -->|assignments| w2
  w1 -->|heartbeats, results| controller
  w2 -->|heartbeats, results| controller

  subgraph machine1[machine]
    w1[mbworker] --> t1[task in a cgroup]
    w1 --> t2[task in a cgroup]
  end
  subgraph machine2[machine]
    w2[mbworker] --> t3[task in a cgroup]
  end
```

- Every change is a command in the replicated log. Nothing is acknowledged, and no worker
  is told anything, before a majority has the command on disk.
- Commands are checked again when they are applied, so a deposed leader can neither
  overcommit a worker nor place a task twice.
- Each assignment of a task has an epoch, and each life of a worker an incarnation. A
  worker that comes back after its tasks were moved finds out, and stops them.

## What works

- `mbctl submit`, `list`, `inspect`, `stop` and `workers`. Requests are deduplicated, so
  they can be repeated across leader changes.
- Placement by free CPU and memory, best fit or spread.
- Tasks as Linux processes with CPU and memory limits enforced by cgroups v2. A task that
  runs out of memory is killed as a whole, and `mbctl inspect` says why.
- `-kill-when-disconnected 10s`, for jobs that must not run twice at the same time: a
  worker that is cut off kills the task, and the replacement waits until the old process
  must be dead. See [the tradeoff](#never-twice-or-always-available).
- Raft without libraries: leader election with pre-vote and check-quorum, log
  replication with fast conflict backtracking, a checksummed write-ahead log, snapshots
  with log compaction, and InstallSnapshot.
- A deterministic simulator that runs the production consensus, scheduling and worker
  code. It drops, delays, duplicates and reorders messages, cuts links in one or both
  directions, and crashes nodes and workers, also in the middle of I/O.

Not included: changing the members of the control plane, authentication, container images,
networking between tasks, priorities.

## Run it

You need Go on Linux with cgroups v2 and a systemd user session. Go 1.21 and later
download the toolchain version pinned in `go.mod` by themselves.

```
make demo              # 3 nodes, 3 workers; run out of memory, kill -9 a worker, then the leader, suspend a worker
scripts/demo.sh 5      # the same with 5 nodes
```

By hand, run `make build` once, then use one terminal per process. Set the variable in
**each** terminal first:

```
export MINI_BORG_PEERS=1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103
```

```
bin/mbnode -id 1 -peers "$MINI_BORG_PEERS" -data /tmp/mb/1      # terminal 1
bin/mbnode -id 2 -peers "$MINI_BORG_PEERS" -data /tmp/mb/2      # terminal 2
bin/mbnode -id 3 -peers "$MINI_BORG_PEERS" -data /tmp/mb/3      # terminal 3
scripts/with-cgroup.sh bin/mbworker -name w1 -peers "$MINI_BORG_PEERS" -dir /tmp/mb/w1 -cpu 2 -memory 2GiB   # terminal 4
bin/mbctl submit -name web -replicas 2 -cpu 0.5 -memory 128MiB sleep 1000   # terminal 5
bin/mbctl inspect 1
```

The output of a task is in the worker's directory under `tasks/<job>.<index>.<epoch>`.

Nothing is authenticated, and whoever can reach a node can run commands on the workers.
Use it only on a trusted network.

### Never twice, or always available

If a worker falls silent, nobody can tell whether it is dead or only cut off. Each job
chooses what happens then:

| | Default | `-kill-when-disconnected T` |
|---|---|---|
| Replacement starts | when the worker is declared lost, after 3 s | 1.01 × T + 2 s later than that |
| The old task may run at the same time | yes, until its worker reconnects | no |
| An outage of the control plane | does not touch running tasks | kills them after T |
| Relies on clocks | no | they run at the same rate within 1%, and a kill takes at most 2 s |

The exclusion holds only under the assumptions in
[DESIGN.md](DESIGN.md#tasks-that-must-not-run-twice). In particular, a machine that sleeps
or is paused past the deadline runs the task for a moment when it goes on. T should be at
least 5 s, so that a change of the leader does not kill anything.

## Test it

```
make test                    # unit, protocol, integration, 2 x 200 simulator seeds
make test-cgroups            # CPU and memory limits hold, including an OOM kill
make race                    # the same under the race detector
make sweep SEEDS=10000       # more seeds
make replay LOAD=raft SEED=42   # replay one seed with a full trace
make mutation                # break the code on purpose; tests must notice
```

After every simulated event the harness checks election safety, log matching, leader
completeness and state machine safety. With the scheduler on top it also checks that no
worker is overcommitted, neither on record nor in reality, and that no task has two
accepted assignments. A task with `-kill-when-disconnected` must have no process left
anywhere when it is given up, although workers hang, their clocks run 1% too fast or too
slow, and kills take up to 2 s. After each run the cluster must recover, every job that fits must
have run, and client histories must be linearizable, using
[porcupine](https://github.com/anishathalye/porcupine). A failure prints the seed that
reproduces it.

## Results

All of these were measured on one laptop: Intel Core 7 150U (12 logical CPUs), 15 GiB
RAM, WSL2 with Linux 6.18, ext4. All nodes share one disk and the loopback network, so
treat the numbers as a baseline for this project and not as a prediction for a
deployment. `make bench` and `make sweep SEEDS=10000 START=1` reproduce them.

### Fault tests

10,000 simulator seeds of each workload pass.

| Workload | Leaders elected | Node crashes | Partitions | Snapshots taken / received | Entries committed | Also |
|---|---|---|---|---|---|---|
| Raft with a key-value store | 64,929 | 157,519 | 131,741 | 123,599 / 11,763 | 396,696 | 300,257 completed client operations |
| Scheduler with workers | 55,171 | 118,406 | 98,302 | 687,950 / 27,934 | 1,866,949 | 166,356 jobs, 284,114 processes, 19,901 worker crashes, 22,009 worker hangs, 36,957 worker partitions, 6,116 racks cut off |

In the second workload, 116,482 processes belonged to jobs with `-kill-when-disconnected`.
The control plane had to wait for the death of 24,712 of them without hearing from their
worker, and none was still alive after the wait.

CI runs seeds 1 to 1,500 on every push, and a weekly job runs 20,000 random ones.

Breaking any one of 39 rules on purpose makes at least one test fail. The simulator
alone finds 30 of the 33 that concern it. The
[walkthrough](WALKTHROUGH.md#does-the-test-harness-work) has the details.

### Resource limits

From `make test-cgroups`, which also runs in CI:

| Task | Limit | Result |
|---|---|---|
| Two busy loops | 0.2 cores | used 0.21 to 0.22 cores |
| The same | 1.5 cores | used 1.51 to 1.53 cores |
| Allocates 100 MiB | 200 MiB | succeeds |
| The same | 50 MiB | killed: `out of memory: used more than 50MiB` |

### Leader failover

Time from killing the leader with SIGKILL until a client's write is committed again, over
100 kills per cluster size:

| Nodes | Min | Median | p95 | Max |
|---|---|---|---|---|
| 3 | 180 ms | 293 ms | 390 ms | 427 ms |
| 5 | 171 ms | 260 ms | 333 ms | 490 ms |

Before each kill, all nodes agree and a random 0 to 200 ms pass. The client tries every
survivor about once per millisecond. Heartbeats are sent every 50 ms and election timeouts
are random in 200 to 400 ms, so most of the time goes into noticing the failure.

### Task recovery

Time from killing a worker with SIGKILL until the control plane knows that its task runs
on another worker, over 20 kills with 3 nodes and 3 workers:

| Job | Min | Median | p95 | Max |
|---|---|---|---|---|
| Default | 2.59 s | 2.74 s | 3.00 s | 3.03 s |
| `-kill-when-disconnected 5s` | 9.68 s | 9.99 s | 10.18 s | 12.60 s |

Workers send heartbeats every 500 ms and are given up after 3 s of silence. The silence is
counted from the last heartbeat, so the time can be shorter than 3 s. Between the new
placement and the report that the task runs, 8 ms passed (difference of the medians).
With the option, the control plane also waits 1.01 × 5 s + 2 s until the old task must be
dead.

### Placement throughput

2,273 jobs per second (median of 5 runs with new clusters; 2,024 to 2,625), each run with
5,000 jobs of one task, 64 clients that each wait for one answer before the next request, 3
nodes and 100 workers. In the median run, a submission was acknowledged after 27 ms and its
worker was told to start it after 70 ms (medians); by then both the job and its placement
had been committed by a majority with fsync. The nodes are real processes. The workers
speak the real protocol but only pretend to start tasks, so this measures the control plane
and not how fast a laptop creates processes.

Other programs used about one core during most of the failover and recovery runs. The
throughput runs were made one by one (`bin/bench throughput -runs 1`), each when the machine
was idle: with a compiler running next to it, the rate fell as low as 1,260.
