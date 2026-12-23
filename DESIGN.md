# mini-borg design

## Goal

A fault-tolerant cluster scheduler in Go. Users submit jobs, the control plane places them on worker machines, enforces CPU and memory limits, and reschedules work when a machine dies.

## Components

| Component | Responsibility |
|---|---|
| mbctl | CLI to submit, list, inspect and stop jobs |
| control plane (3 or 5 replicas) | Stores cluster state through Raft; the leader schedules |
| worker agent | Sends heartbeats, runs and monitors tasks |

All RPCs use gRPC with Protocol Buffers.

## Raft

Implemented from scratch following the Raft paper: leader election, log replication, persistence, then snapshots. No Raft libraries. The transport, clock and storage sit behind interfaces so tests can drop, delay and reorder messages deterministically.

The implementation has three layers:

| Layer | Package | Role |
|---|---|---|
| Core | `internal/raft` | Pure state machine. Inputs: Tick, Step, Propose. Outputs: state to persist, messages to send, entries to apply |
| Driver | `internal/node` | Persists, sends and applies the outputs in that order through the Storage, Transport and Clock interfaces |
| I/O | `internal/wal`, `internal/transport` | Write-ahead log with checksums and fsync; gRPC streams |

The core sees time only as ticks. The simulator in `internal/sim` runs the core, the driver and the write-ahead log unchanged, and replaces only the network, the disk and the clock.

Extensions to the basic algorithm: pre-vote, check-quorum, fast conflict backtracking, and a no-op entry at the start of each term.

## Scheduling

Filter workers that have enough free CPU and memory, then score them (best fit first, spread as an alternative). Placement decisions go through the Raft log before a worker is told to start anything.

## Failure handling

A worker that misses heartbeats is marked dead and its tasks are rescheduled. A partitioned worker may still be running old tasks, so each assignment carries an epoch and stale assignments are stopped when the worker reconnects.

## Isolation

Tasks are Linux processes limited with cgroups v2. Development on macOS or Windows runs workers inside Docker or a Linux VM.

## Milestones

| Dates | Done when |
|---|---|
| Dec 23-29 (done) | Raft elects a leader and replicates a log under fault tests |
| Dec 30-Jan 5 | Jobs run on workers and survive a worker or leader death |
| Jan 6-11 | Snapshots, cgroup limits, benchmarks, README |

## Measurements to publish

Leader failover time, task recovery time after a worker dies, jobs placed per second, and the number of randomized fault-test runs passed.

## Out of scope

Container images, networking between tasks, authentication, multi-tenancy.

## Changes from the original design

- **Check-quorum was added.** It was not planned. Pre-vote makes followers refuse elections while they hear a leader, so a leader that can send but not receive would block the cluster forever: it commits nothing, yet nobody can replace it. A leader now steps down when a majority has been silent for one election timeout.
- **Raft messages use one-way streams, not request/response RPCs.** The core treats every message as independent, so a reply is just another message. This keeps the core free of pending calls and lets the simulator lose requests and replies separately.
- **Two tools were added:** `mbnode` runs a bare Raft member and `raftctl` inspects one. They stand in for the control plane until it exists. `mbctl` remains reserved for the job CLI.
