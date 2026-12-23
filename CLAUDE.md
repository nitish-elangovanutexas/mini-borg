# mini-borg

A cluster scheduler in Go on top of a from-scratch Raft. Read DESIGN.md for the
plan and WALKTHROUGH.md for why things are the way they are.

## Status

All three milestones are complete: Raft under fault tests; scheduler, workers and
`mbctl`; snapshots, cgroup limits and benchmarks. Jobs can ask that their tasks die when
a worker is cut off (`-kill-when-disconnected`).

## Commands

| Command | Purpose |
|---|---|
| `make check` | Everything CI runs except the demo |
| `make test` / `make race` | All tests, with 200 simulator seeds per workload |
| `make sweep SEEDS=10000 START=1` | Simulator sweep, both workloads |
| `make replay LOAD=cluster SEED=42` | Replay one seed with a full trace; `LOAD` is `raft` or `cluster` |
| `scripts/random-sweep.sh 20000` | Sweep from a random first seed; runs weekly in CI |
| `make mutation` | Break the code on purpose; every mutation must be caught |
| `make test-cgroups` | Prove that CPU and memory limits are enforced; needs a systemd user session |
| `make lint` | gofmt, vet, staticcheck |
| `make proto` | Regenerate protobuf code (downloads the pinned protoc) |
| `make demo` | 3 local nodes and 3 workers; kill a worker and the leader |
| `make bench` | Measure failover, task recovery and placement; keep the machine idle |

One test: `go test ./internal/raft -run TestFigure8`.

## Layout

| Path | Contents |
|---|---|
| `internal/raft` | Protocol core: a pure state machine |
| `internal/node` | Driver. `Replica` is synchronous, `Node` adds the goroutine |
| `internal/wal` | Durable log |
| `internal/transport` | Raft messages over gRPC |
| `internal/cluster` | Replicated state machine: jobs, tasks, workers, sessions |
| `internal/scheduler` | Placement: a pure function of the state |
| `internal/controller` | What the leader does: place, record reports, expire workers. No goroutines |
| `internal/agent` | Worker protocol. `Agent` is synchronous, `Run` adds goroutines and streams |
| `internal/executor` | Runs tasks as Linux processes in cgroups (`cgroup.go`), with a watchdog process for tasks that have a deadline (`watchdog.go`) |
| `internal/server`, `internal/client` | gRPC APIs, both ends; `internal/wire` converts types |
| `internal/sim` | Deterministic simulator, for tests only. `world.go` has nodes, network and faults; workloads are `raft` (`kv.go`, `client.go`) and `cluster` (`cluster.go`, `worker.go`) |
| `proto/raftpb`, `proto/clusterpb` | Protobuf schemas and generated code |
| `cmd/mbnode`, `cmd/mbworker`, `cmd/mbctl` | Control plane node, worker agent, job CLI |
| `cmd/raftctl`, `cmd/bench` | Raft inspection, measurements |
| `test/mutations/<workload>` | Patches used by `make mutation`; `executor` has no simulator workload |
| `tools` | Separate module that pins developer tools |

## Invariants

Breaking one of these is a correctness bug even if the tests pass.

1. `internal/raft` has no goroutines, clocks, I/O, or randomness other than
   `Config.Rand`. It must not iterate over a map where order affects output.
2. Persist, then send, then apply. Only `Replica.Flush` decides this order. A
   received snapshot is loaded before the entries that follow it.
3. A leader commits by counting replicas only for entries of its own term.
4. The log is truncated only at a real conflict, and never at or below commit.
5. A follower acknowledges and commits only up to the last entry covered by the
   message it is handling, not up to the end of its log.
6. `raft.Entry` values are immutable, and log slices are never overwritten in place.
7. Log positions are absolute `Index` values. Only `internal/raft/log.go` converts
   them to slice offsets, because compaction moves the start of the log.
8. After a failed `Save` the node stops. It never retries.
9. `internal/sim` draws all randomness from the seeded generator and uses no
   goroutines or real time. No binary imports it.

10. `internal/cluster` applies commands deterministically: no clock, randomness, or
    map iteration that affects results.
11. Every command is validated when it is applied. Capacity, worker incarnation and
    task epoch are never taken on trust from the proposer.
12. Workers are told only what is committed. An agent ignores other incarnations and
    older versions, and registers only while it runs nothing.
13. A task holds its resources until its worker reports the exit or is lost.
14. A snapshot covers only applied entries and contains everything that affects later
    commands, including client sessions. A follower never installs one at or below its
    commit index, and keeps the entries after it if its log matches.
15. A task's process is created inside its cgroup, never moved there. Its end is
    reported only when the cgroup is empty.
16. Whatever changes a worker's assignments also sets `Worker.changed`. Streams to
    workers look at nothing else.
17. A new log file gets its name only after its contents are durable, and nothing is
    acknowledged before the directory is synced. A damaged first frame is corruption.
18. A task with a `DisconnectTimeout` is placed again only after a `Dead` command, a
    report of its exit, or a registration that names the incarnation it ran on.
19. A lease counts from when the worker sent a report, and is renewed only by a command.
    The wait for its end begins at a time read after the loss was seen in the state.
20. Programs that use `internal/executor` call `executor.WatchdogMain` first in `main`.
    Nothing but the agent may hold the write end of a watchdog's pipe.

## Conventions

- A changed or new protocol rule needs a targeted test in its package and a patch in
  `test/mutations` that removes the rule.
- If a mutation patch no longer applies, update the patch. Do not delete it.
- When a seed fails, find out first whether the code or the simulator is wrong.
  Record real bugs in WALKTHROUGH.md with seed, symptom, cause and fix.
- Changing the simulator changes what every seed means. Push CI runs fixed seeds, so
  a red build is caused by the commit.
- The numbers in README.md and the mutation tables in WALKTHROUGH.md belong to one
  version of the code. Measure again when it changes in a way that matters to them.
- Publish only measured numbers, together with how they were measured.
- Comments explain why. Errors are wrapped with a package prefix (`wal: ...`).
- If the code departs from DESIGN.md, update DESIGN.md and say why.
