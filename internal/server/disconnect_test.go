//go:build linux

package server

import (
	"context"
	"errors"
	"maps"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/executor"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

// timers is an agent.Runtime whose tasks are timers that go off at the deadline. The
// executor's tests cover real processes, which need cgroups for this.
type timers struct {
	ended chan agent.Ended

	mu    sync.Mutex
	tasks map[agent.Key]*timer
}

type timer struct {
	kill       *time.Timer
	start, end time.Time
}

func (r *timers) Start(k agent.Key, _ cluster.JobSpec, deadline time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tasks[k] = &timer{start: time.Now(), kill: time.AfterFunc(deadline-executor.Clock(), func() {
		r.finish(k, cluster.Exit{Code: -1, Disconnected: true})
	})}
}

func (r *timers) Extend(k agent.Key, deadline time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if t := r.tasks[k]; t.kill.Stop() {
		t.kill.Reset(deadline - executor.Clock())
	}
}

func (r *timers) Stop(k agent.Key) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.tasks[k].kill.Stop() {
		go r.finish(k, cluster.Exit{Code: -1, Reason: "stopped"})
	}
}

func (r *timers) finish(k agent.Key, exit cluster.Exit) {
	r.mu.Lock()
	r.tasks[k].end = time.Now()
	r.mu.Unlock()
	r.ended <- agent.Ended{Key: k, Exit: exit}
}

// executions adds every execution so far to all, by epoch.
func (r *timers) executions(all map[uint64]timer) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for k, t := range r.tasks {
		all[k.Epoch] = *t
	}
}

var errCut = errors.New("cut off")

// link is a worker's connection to the control plane, which can be cut.
type link struct {
	agent.ControlPlane
	cut chan struct{}
}

func (l *link) Connect(ctx context.Context) (agent.Stream, error) {
	select {
	case <-l.cut:
		return nil, errCut
	default:
	}
	s, err := l.ControlPlane.Connect(ctx)
	return &cuttable{s, l.cut}, err
}

type cuttable struct {
	agent.Stream
	cut chan struct{}
}

func (s *cuttable) Recv() (cluster.Assignments, error) {
	as, err := s.Stream.Recv()
	select {
	case <-s.cut:
		return cluster.Assignments{}, errCut
	default:
		return as, err
	}
}

func (tc *testCluster) startMortalWorker(name string) (*timers, *link) {
	r := &timers{ended: make(chan agent.Ended), tasks: map[agent.Key]*timer{}}
	l := &link{tc.client, make(chan struct{})}
	ctx, cancel := context.WithCancel(tc.ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		agent.Run(ctx, agent.Config{
			Worker:    cluster.Registration{Worker: name, Capacity: cluster.Resources{CPUMilli: 1000, MemoryBytes: 1 << 30}, Watchdog: true},
			Heartbeat: 100 * time.Millisecond, Logger: discard(), Clock: executor.Clock,
		}, l, r, r.ended)
	}()
	tc.t.Cleanup(func() { cancel(); <-done })
	return r, l
}

func (tc *testCluster) submitMortal(timeout time.Duration) cluster.JobID {
	tc.t.Helper()
	session, err := tc.client.OpenSession(tc.ctx)
	if err != nil {
		tc.t.Fatal(err)
	}
	id, err := session.Submit(tc.ctx, cluster.JobSpec{
		Name: "mortal", Command: []string{"x"}, Replicas: 1, Strategy: cluster.BestFit, DisconnectTimeout: timeout,
		Resources: cluster.Resources{CPUMilli: 1000, MemoryBytes: 1 << 20},
	})
	if err != nil {
		tc.t.Fatal(err)
	}
	return id
}

func TestReplacementWaitsForTheOldTask(t *testing.T) {
	t.Parallel()
	tc := newTestCluster(t)
	a, linkA := tc.startMortalWorker("a")
	job := tc.submitMortal(time.Second)
	tc.waitJob(job, "running", allRunning)
	b, _ := tc.startMortalWorker("b")
	time.Sleep(1500 * time.Millisecond) // longer than the timeout, so the lease was renewed
	if j := tc.waitJob(job, "running", allRunning); j.Tasks[0].Epoch != 1 {
		t.Fatalf("a connected task was given up: %v", j.Tasks[0])
	}

	close(linkA.cut)
	cut := time.Now()
	tc.waitJob(job, "unreachable", func(j *clusterpb.Job) bool { return j.Tasks[0].State == string(cluster.Unreachable) })
	tc.waitJob(job, "running on b", func(j *clusterpb.Job) bool { return allRunning(j) && j.Tasks[0].Worker == "b" })
	// On a busy machine the task may have moved more than once.
	all := map[uint64]timer{}
	a.executions(all)
	b.executions(all)
	var last timer
	for _, epoch := range slices.Sorted(maps.Keys(all)) {
		e := all[epoch]
		t.Logf("epoch %d: from %v to %v after the cut", epoch, e.start.Sub(cut), e.end.Sub(cut))
		if epoch > 1 && (last.end.IsZero() || e.start.Before(last.end)) {
			t.Errorf("epoch %d began before the one before it had ended", epoch)
		}
		last = e
	}
	if len(all) < 2 || all[1].end.Sub(cut) > time.Second+cluster.KillMargin {
		t.Errorf("executions = %+v, want the first to end about 1s after the cut", all)
	}
}

// Losing a leader takes less time than a sensible timeout, so nobody should notice.
func TestLeaseSurvivesLeaderChange(t *testing.T) {
	t.Parallel()
	tc := newTestCluster(t)
	tc.startMortalWorker("a")
	job := tc.submitMortal(3 * time.Second)
	tc.waitJob(job, "running", allRunning)
	tc.stop(tc.leader())
	time.Sleep(4 * time.Second)
	if j := tc.waitJob(job, "running", allRunning); j.Tasks[0].Epoch != 1 || j.Tasks[0].Lost != 0 {
		t.Errorf("task = %v, want it undisturbed", j.Tasks[0])
	}
}
