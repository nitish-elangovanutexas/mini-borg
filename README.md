# mini-borg

Fault-tolerant cluster scheduler in Go with a from-scratch Raft implementation.

**Status:** jobs run on workers and survive the death of a worker or of the leading
control plane node. More benchmarks come next; see [DESIGN.md](DESIGN.md) for the plan and [WALKTHROUGH.md](WALKTHROUGH.md) for
design decisions and bugs.

## What works

- Submitting, listing, inspecting and stopping jobs with `mbctl`. Requests are
  deduplicated, so they can be repeated across leader changes.
- Placement by free CPU and memory, best fit or spread. Every placement is committed
  through Raft, and checked again when it is applied, before a worker hears of it.
- Workers that run tasks as Linux processes with CPU and memory limits enforced by
  cgroups v2, and rescheduling when a worker is lost.
  Epochs and incarnations keep a worker that comes back from doing harm.
- Raft without libraries: leader election with pre-vote and check-quorum, log
  replication with fast conflict backtracking, persistence in a checksummed
  write-ahead log, and snapshots with log compaction.
- A deterministic simulator that runs the production consensus, scheduling and worker
  code. It drops, delays, duplicates and reorders messages, cuts links in one or both
  directions, and crashes nodes and workers, also in the middle of I/O.

## Run it

You need Go on Linux with cgroups v2 and a systemd user session. Go 1.21 and later download the toolchain version pinned in
`go.mod` by themselves.

```
make demo              # 3 nodes and 3 workers; kill -9 a worker, then the leader
scripts/demo.sh 5      # the same with 5 nodes
```

By hand, with one terminal per process:

```
make build
export MINI_BORG_PEERS=1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103
bin/mbnode -id 1 -peers $MINI_BORG_PEERS -data /tmp/mb/1        # likewise for 2 and 3
scripts/with-cgroup.sh bin/mbworker -name w1 -peers $MINI_BORG_PEERS -dir /tmp/mb/w1 -cpu 2 -memory 2GiB
bin/mbctl submit -name web -replicas 2 -cpu 0.5 -memory 128MiB sleep 1000
bin/mbctl inspect 1
```

The output of a task is in the worker's directory under `tasks/<job>.<index>.<epoch>`.

Nothing is authenticated, and whoever can reach a node can run commands on the workers.
Use it only on a trusted network.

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
accepted assignments. After each run the cluster must recover, every job that fits must
have run, and client histories must be linearizable, using
[porcupine](https://github.com/anishathalye/porcupine). A failure prints the seed that
reproduces it.

## Results

### Fault tests

10,000 simulator seeds of each workload pass (`make sweep SEEDS=10000 START=1`, 66 s on
the laptop described below).

| Workload | Leaders elected | Node crashes | Partitions | Entries committed | Also |
|---|---|---|---|---|---|
| Raft with a key-value store | 60,854 | 149,633 | 131,628 | 425,572 | 329,936 completed client operations |
| Scheduler with workers | 60,516 | 150,049 | 131,295 | 814,605 | 90,854 jobs, 186,952 processes, 28,804 worker crashes, 59,295 worker partitions |

CI runs seeds 1 to 1,500 on every push, and a weekly job runs 20,000 random ones.

Removing any one of 19 rules of the protocols makes at least one test fail;
the [walkthrough](WALKTHROUGH.md#does-the-test-harness-work) has the details.

### Leader failover time

Time from killing the leader until a client's write is committed again, over 100 kills
per cluster size:

| Nodes | Min | Median | p95 | Max |
|---|---|---|---|---|
| 3 | 178 ms | 292 ms | 383 ms | 587 ms |
| 5 | 193 ms | 284 ms | 390 ms | 535 ms |

`make build && bin/failover -nodes 3 -trials 100` reproduces this. The tool ([cmd/failover](cmd/failover/main.go)) runs
real `mbnode` processes on one machine and repeats: wait until all nodes agree, wait
a random 0 to 200 ms, kill the leader with SIGKILL, and measure the time until a
client that tries every survivor about once per millisecond gets a write committed.
Then it restarts the killed node.

Setup: Intel Core 7 150U laptop, WSL2 (Linux 6.18), ext4, loopback network, 50 ms
heartbeats, election timeouts random in 200 to 400 ms. Appending 200 bytes with fsync
took 2.2 ms at the median. All nodes share one disk and there is no real network, so
treat the numbers as a baseline for this project and not as a prediction for a
deployment.
