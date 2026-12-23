# mini-borg

Fault-tolerant cluster scheduler in Go with a from-scratch Raft implementation.

**Status:** the replicated log is done and tested under faults. The scheduler,
worker agents and snapshots come next; see [DESIGN.md](DESIGN.md) for the plan and
[WALKTHROUGH.md](WALKTHROUGH.md) for design decisions and bugs.

## What works

- Raft without libraries: leader election with pre-vote and check-quorum, log
  replication with fast conflict backtracking, and persistence. The core is a
  deterministic state machine without I/O.
- A write-ahead log with checksums, fsync and torn-write recovery, and a gRPC
  transport.
- A deterministic simulator that runs the production driver and write-ahead log. It
  drops, delays, duplicates and reorders messages, cuts links in one or both
  directions, and crashes nodes in the middle of I/O with loss of unsynced writes.

## Run it

You need Go on Linux. macOS should work but is untested. Go 1.21 and later download the
toolchain version pinned in `go.mod` by themselves.

```
make demo              # 3 nodes: elect, replicate, kill -9 the leader, recover
scripts/demo.sh 5      # the same with 5 nodes
```

By hand, with one `mbnode` per terminal:

```
make build
PEERS=1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103
bin/mbnode -id 1 -peers $PEERS -data /tmp/mb/1     # likewise for 2 and 3
bin/raftctl -peers $PEERS propose hello
bin/raftctl -peers $PEERS status
```

Nodes have no authentication. Run them only on a trusted network.

## Test it

```
make test                    # unit, protocol, integration, 200 simulator seeds
make race                    # the same under the race detector
make sweep SEEDS=10000       # more seeds
make replay SEED=42          # replay one seed with a full trace
make mutation                # break the code on purpose; tests must notice
```

After every simulated event the harness checks election safety, log matching, leader
completeness and state machine safety. After each run it checks that the cluster
recovers and that client histories are linearizable, using
[porcupine](https://github.com/anishathalye/porcupine). A failure prints the seed
that reproduces it.

## Results

### Fault tests

10,000 simulator seeds pass (`make sweep SEEDS=10000 START=1`, 50 s on the laptop
described below). Together they contain 60,854 elected leaders, 149,633 crashes,
131,628 partitions, 425,572 committed entries and 329,936 completed client
operations. CI runs seeds 1 to 1,500 on every push, and a weekly job runs 20,000 random ones.

Removing any one of nine protocol or durability rules makes at least one test fail;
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
