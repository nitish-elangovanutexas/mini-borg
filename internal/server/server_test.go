//go:build linux

package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/executor"
	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/transport"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wal"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

const testWorkerTimeout = 500 * time.Millisecond

// member is a full node: WAL on disk, gRPC over loopback, real time.
type member struct {
	node    *node.Node
	storage *wal.WAL
	network *transport.Transport
	server  *Server
}

// testCluster runs every production component in this process.
type testCluster struct {
	t       *testing.T
	ctx     context.Context
	peers   map[raft.NodeID]string
	dir     string
	members map[raft.NodeID]*member
	client  *client.Client

	compaction node.Compaction // for nodes started from now on
}

var clusters atomic.Int32

func newTestCluster(t *testing.T) *testCluster {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	tc := &testCluster{t: t, ctx: ctx, peers: map[raft.NodeID]string{}, dir: t.TempDir(), members: map[raft.NodeID]*member{}}
	// Every cluster has a loopback address of its own. On 127.0.0.1 an outgoing
	// connection of any process could take the port of a node that is down.
	host := fmt.Sprintf("127.0.1.%d", clusters.Add(1))
	listeners := map[raft.NodeID]net.Listener{}
	for id := raft.NodeID(1); id <= 3; id++ {
		l, err := net.Listen("tcp", host+":0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id], tc.peers[id] = l, l.Addr().String()
	}
	for id, l := range listeners {
		tc.start(id, l)
	}
	t.Cleanup(func() {
		for id := range tc.members {
			tc.stop(id)
		}
	})
	c, err := client.New(tc.peers)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	tc.client = c
	return tc
}

func (tc *testCluster) start(id raft.NodeID, l net.Listener) {
	t := tc.t
	t.Helper()
	if l == nil {
		var err error
		if l, err = net.Listen("tcp", tc.peers[id]); err != nil {
			t.Fatal(err)
		}
	}
	storage, err := wal.Open(fmt.Sprintf("%s/node%d", tc.dir, id))
	if err != nil {
		t.Fatal(err)
	}
	network, err := transport.New(id, tc.peers)
	if err != nil {
		t.Fatal(err)
	}
	machine := cluster.NewMachine()
	n, err := node.Start(node.Config{ID: id, Peers: slices.Collect(maps.Keys(tc.peers)), Logger: discard(), Compaction: tc.compaction}, storage, network, machine)
	if err != nil {
		t.Fatal(err)
	}
	m := &member{node: n, storage: storage, network: network, server: New(n, machine, testWorkerTimeout)}
	go func() { _ = m.server.Serve(l) }()
	tc.members[id] = m
}

func (tc *testCluster) stop(id raft.NodeID) {
	tc.t.Helper()
	m := tc.members[id]
	delete(tc.members, id)
	m.server.Stop()
	m.node.Stop()
	if err := m.network.Close(); err != nil {
		tc.t.Error(err)
	}
	if err := m.storage.Close(); err != nil {
		tc.t.Error(err)
	}
}

func (tc *testCluster) leader() raft.NodeID {
	tc.t.Helper()
	id, err := tc.client.Leader(tc.ctx)
	if err != nil {
		tc.t.Fatal(err)
	}
	return id
}

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// startWorker runs an agent with real processes. The returned function stops it
// gracefully; it runs at the end of the test in any case.
func (tc *testCluster) startWorker(name string, cpu int64) (stop func()) {
	t := tc.t
	t.Helper()
	exec, err := executor.New(executor.Config{Dir: t.TempDir(), Grace: 100 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(tc.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		agent.Run(ctx, agent.Config{
			Worker:    cluster.Registration{Worker: name, Capacity: cluster.Resources{CPUMilli: cpu, MemoryBytes: 1 << 30}},
			Heartbeat: 100 * time.Millisecond, Logger: discard(),
		}, tc.client, exec, exec.Ended())
		_ = exec.Close()
	}()
	stop = func() { cancel(); <-done }
	t.Cleanup(stop)
	return stop
}

func (tc *testCluster) submit(replicas int, strategy cluster.Strategy, command ...string) cluster.JobID {
	tc.t.Helper()
	session, err := tc.client.OpenSession(tc.ctx)
	if err != nil {
		tc.t.Fatal(err)
	}
	id, err := session.Submit(tc.ctx, cluster.JobSpec{
		Name: "job", Command: command, Replicas: replicas, Strategy: strategy,
		Resources: cluster.Resources{CPUMilli: 1000, MemoryBytes: 1 << 20},
	})
	if err != nil {
		tc.t.Fatal(err)
	}
	return id
}

// waitJob polls until the job satisfies a condition.
func (tc *testCluster) waitJob(id cluster.JobID, what string, ok func(*clusterpb.Job) bool) *clusterpb.Job {
	tc.t.Helper()
	var last *clusterpb.Job
	for {
		job, err := tc.client.Job(tc.ctx, id)
		if err != nil {
			tc.t.Fatalf("waiting until job %d is %s: %v; last seen: %v", id, what, err, last)
		}
		if ok(job) {
			return job
		}
		last = job
		time.Sleep(10 * time.Millisecond)
	}
}

func allRunning(j *clusterpb.Job) bool {
	return !slices.ContainsFunc(j.Tasks, func(t *clusterpb.Task) bool { return t.State != string(cluster.Running) })
}

func hasSummary(want string) func(*clusterpb.Job) bool {
	return func(j *clusterpb.Job) bool { return j.Summary == want }
}

func TestClusterSurvivesLeaderLoss(t *testing.T) {
	t.Parallel()
	tc := newTestCluster(t)
	tc.startWorker("a", 4000)
	service := tc.submit(2, cluster.BestFit, "sleep", "1000")
	before := tc.waitJob(service, "running", allRunning)

	leader := tc.leader()
	follower := leader%3 + 1
	if _, err := tc.client.Barrier(tc.ctx, follower); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("barrier on a follower: %v, want FailedPrecondition", err)
	}
	tc.stop(leader)
	short := tc.submit(1, cluster.BestFit, "true")
	tc.waitJob(short, "succeeded", hasSummary("succeeded"))

	// The running tasks were neither lost nor started again.
	after := tc.waitJob(service, "running", allRunning)
	for i := range after.Tasks {
		if after.Tasks[i].Epoch != before.Tasks[i].Epoch || after.Tasks[i].Lost != 0 {
			t.Errorf("task %d changed from %v to %v during the leader change", i, before.Tasks[i], after.Tasks[i])
		}
	}

	tc.start(leader, nil)
	var all []*raftpb.StatusResponse
	all, err := tc.client.Converged(tc.ctx)
	if err != nil {
		t.Fatalf("%v: %v", err, all)
	}
}

// A node that was down while its peers compacted their logs catches up from a
// snapshot that crosses the network and both disks, and can restart from it.
func TestNodeCatchesUpFromSnapshot(t *testing.T) {
	t.Parallel()
	tc := newTestCluster(t)
	tc.compaction = node.Compaction{Every: 20, Keep: 5}
	for id := raft.NodeID(1); id <= 3; id++ {
		tc.stop(id)
		tc.start(id, nil)
	}
	tc.startWorker("a", 4000)
	service := tc.submit(2, cluster.BestFit, "sleep", "1000")
	tc.waitJob(service, "running", allRunning)

	down := tc.leader()%3 + 1
	missed := tc.members[down].node.Status().LastIndex
	tc.stop(down)
	for range 60 {
		if _, err := tc.client.BarrierOnLeader(tc.ctx); err != nil {
			t.Fatal(err)
		}
	}
	if base := tc.members[tc.leader()].node.Status().Base.Index; base <= missed {
		t.Fatalf("the leader still has all entries after %d (base %d), so no snapshot is needed", missed, base)
	}
	for range 2 { // the second time, the node starts from the received snapshot
		tc.start(down, nil)
		if all, err := tc.client.Converged(tc.ctx); err != nil {
			t.Fatalf("%v: %v", err, all)
		}
		if st := tc.members[down].node.Status(); st.Snapshot.Index <= missed {
			t.Errorf("status = %+v, want a snapshot after %d", st, missed)
		}
		tc.stop(down)
	}
	tc.start(down, nil)
	tc.waitJob(service, "running", allRunning)
}

func TestTasksMoveWhenAWorkerDies(t *testing.T) {
	t.Parallel()
	tc := newTestCluster(t)
	stopA := tc.startWorker("a", 4000)
	job := tc.submit(2, cluster.BestFit, "sleep", "1000")
	tc.waitJob(job, "running", allRunning)
	tc.startWorker("b", 4000)
	stopA()
	after := tc.waitJob(job, "running on b", func(j *clusterpb.Job) bool {
		return allRunning(j) && j.Tasks[0].Worker == "b" && j.Tasks[1].Worker == "b"
	})
	for i, task := range after.Tasks {
		if task.Lost != 1 || task.Epoch != 2 {
			t.Errorf("task %d = %v, want it lost once and in epoch 2", i, task)
		}
	}
}

func TestJobLifecycle(t *testing.T) {
	t.Parallel()
	tc := newTestCluster(t)
	tc.startWorker("a", 1000) // room for one task at a time
	service := tc.submit(1, cluster.BestFit, "sleep", "1000")
	tc.waitJob(service, "running", allRunning)
	waiting := tc.submit(1, cluster.BestFit, "sh", "-c", "exit 3")
	if j := tc.waitJob(waiting, "known", func(*clusterpb.Job) bool { return true }); j.Summary != "pending" {
		t.Errorf("job without room is %s, want pending", j.Summary)
	}

	session, err := tc.client.OpenSession(tc.ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := session.Stop(tc.ctx, service); err != nil {
		t.Fatal(err)
	}
	tc.waitJob(service, "stopped", hasSummary("stopped"))
	j := tc.waitJob(waiting, "failed", hasSummary("failed"))
	if exit := j.Tasks[0].LastExit; exit.GetCode() != 3 {
		t.Errorf("exit = %v, want code 3", exit)
	}

	if err := session.Stop(tc.ctx, 999); status.Code(err) != codes.NotFound {
		t.Errorf("stop of an unknown job: %v, want NotFound", err)
	}
	if _, err := session.Submit(tc.ctx, cluster.JobSpec{Name: "bad"}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("invalid job: %v, want InvalidArgument", err)
	}
	workers, err := tc.client.Workers(tc.ctx)
	if err != nil || len(workers) != 1 || workers[0].Free.CpuMilli != 1000 {
		t.Errorf("workers = %v, %v; want one with all resources free", workers, err)
	}
}
