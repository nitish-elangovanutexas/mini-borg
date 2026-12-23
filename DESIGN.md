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

## Scheduling

Filter workers that have enough free CPU and memory, then score them (best fit first, spread as an alternative). Placement decisions go through the Raft log before a worker is told to start anything.

## Failure handling

A worker that misses heartbeats is marked dead and its tasks are rescheduled. A partitioned worker may still be running old tasks, so each assignment carries an epoch and stale assignments are stopped when the worker reconnects.

## Isolation

Tasks are Linux processes limited with cgroups v2. Development on macOS or Windows runs workers inside Docker or a Linux VM.

## Milestones

| Dates | Done when |
|---|---|
| Dec 23-29 | Raft elects a leader and replicates a log under fault tests |
| Dec 30-Jan 5 | Jobs run on workers and survive a worker or leader death |
| Jan 6-11 | Snapshots, cgroup limits, benchmarks, README |

## Measurements to publish

Leader failover time, task recovery time after a worker dies, jobs placed per second, and the number of randomized fault-test runs passed.

## Out of scope

Container images, networking between tasks, authentication, multi-tenancy.
