# mini-borg

A cluster scheduler in Go on top of a from-scratch Raft. Read DESIGN.md for the
plan and WALKTHROUGH.md for why things are the way they are.

## Status

Milestone 1 of 3 (Raft under fault tests) is complete. Not started: scheduler,
workers, `mbctl` (milestone 2); snapshots, cgroups, benchmarks (milestone 3).

## Commands

| Command | Purpose |
|---|---|
| `make check` | Everything CI runs except the demo |
| `make test` / `make race` | All tests, with 200 simulator seeds |
| `make sweep SEEDS=10000 START=1` | Simulator sweep |
| `make replay SEED=42` | Replay one seed with a full trace |
| `make mutation` | Break the code on purpose; every mutation must be caught |
| `make lint` | gofmt, vet, staticcheck |
| `make proto` | Regenerate protobuf code (downloads the pinned protoc) |
| `make demo` | 3 local nodes, kill the leader, recover |
| `make failover` | Measure failover time |

One test: `go test ./internal/raft -run TestFigure8`.

## Layout

| Path | Contents |
|---|---|
| `internal/raft` | Protocol core: a pure state machine |
| `internal/node` | Driver. `Replica` is synchronous, `Node` adds the goroutine |
| `internal/wal` | Durable log |
| `internal/transport` | Raft messages over gRPC |
| `internal/server`, `internal/client` | Control API, both ends |
| `internal/sim` | Deterministic simulator, for tests only |
| `proto/raftpb` | Protobuf schema and generated code |
| `cmd/mbnode`, `cmd/raftctl`, `cmd/failover` | Node, inspection tool, measurement |
| `test/mutations` | Patches used by `make mutation` |
| `tools` | Separate module that pins developer tools |

## Invariants

Breaking one of these is a correctness bug even if the tests pass.

1. `internal/raft` has no goroutines, clocks, I/O, or randomness other than
   `Config.Rand`. It must not iterate over a map where order affects output.
2. Persist, then send, then apply. Only `Replica.Flush` decides this order.
3. A leader commits by counting replicas only for entries of its own term.
4. The log is truncated only at a real conflict, and never at or below commit.
5. A follower acknowledges and commits only up to the last entry covered by the
   message it is handling, not up to the end of its log.
6. `raft.Entry` values are immutable, and log slices are never overwritten in place.
7. Log positions are absolute `Index` values. Only `internal/raft/log.go` converts
   them to slice offsets, so that compaction can be added later.
8. After a failed `Save` the node stops. It never retries.
9. `internal/sim` draws all randomness from the seeded generator and uses no
   goroutines or real time. No binary imports it.

## Conventions

- A changed or new protocol rule needs a targeted test in `internal/raft` and a
  patch in `test/mutations` that removes the rule.
- If a mutation patch no longer applies, update the patch. Do not delete it.
- When a seed fails, find out first whether the code or the simulator is wrong.
  Record real bugs in WALKTHROUGH.md with seed, symptom, cause and fix.
- Changing the simulator changes what every seed means.
- Publish only measured numbers, together with how they were measured.
- Comments explain why. Errors are wrapped with a package prefix (`wal: ...`).
- If the code departs from DESIGN.md, update DESIGN.md and say why.
