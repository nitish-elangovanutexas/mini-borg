package scheduler

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

type fixture struct {
	t *testing.T
	m *cluster.Machine
	i raft.Index
}

func (f *fixture) apply(c cluster.Command) uint64 {
	f.t.Helper()
	f.i++
	res := f.m.Apply(raft.Entry{Index: f.i, Data: c.Encode()}).(cluster.Result)
	if res.Err != "" {
		f.t.Fatalf("%s: %v", c.Encode(), res.Err)
	}
	return res.ID
}

func newFixture(t *testing.T, workers ...cluster.Resources) *fixture {
	f := &fixture{t: t, m: cluster.NewMachine()}
	for i, c := range workers {
		f.apply(cluster.Command{Register: &cluster.Registration{Worker: fmt.Sprintf("w%d", i+1), Capacity: c}})
	}
	return f
}

func (f *fixture) submit(replicas int, need cluster.Resources, strategy cluster.Strategy) {
	f.t.Helper()
	session := f.apply(cluster.Command{OpenSession: true})
	f.apply(cluster.Command{Session: session, Seq: 1, Submit: &cluster.JobSpec{
		Name: "job", Command: []string{"x"}, Replicas: replicas, Resources: need, Strategy: strategy,
	}})
}

// plan returns "task->worker" for every placement, and commits them.
func (f *fixture) plan(limit int) []string {
	var plan []cluster.Placement
	f.m.Read(func(s *cluster.State) { plan = Plan(s, limit) })
	var out []string
	for _, p := range plan {
		out = append(out, fmt.Sprintf("%v->%s", p.Task, p.Worker))
	}
	f.apply(cluster.Command{Place: plan})
	placed := 0
	f.m.Read(func(s *cluster.State) {
		for _, w := range s.Workers() {
			placed += len(w.Tasks())
		}
	})
	if placed < len(plan) {
		f.t.Errorf("the state accepted %d of %d placements", placed, len(plan))
	}
	return out
}

func (f *fixture) requirePlan(want ...string) {
	f.t.Helper()
	if got := f.plan(100); !slices.Equal(got, want) {
		f.t.Errorf("plan = %v, want %v", got, want)
	}
}

func res(cpu, mem int64) cluster.Resources {
	return cluster.Resources{CPUMilli: cpu, MemoryBytes: mem}
}

func TestBestFitFillsTheTightestWorker(t *testing.T) {
	f := newFixture(t, res(4000, 400), res(2000, 200), res(3000, 300))
	f.submit(3, res(1000, 100), cluster.BestFit)
	f.requirePlan("1.0->w2", "1.1->w2", "1.2->w3")
	// The large gap on w1 is still there for a large task.
	f.submit(1, res(4000, 400), cluster.BestFit)
	f.requirePlan("2.0->w1")
}

func TestSpreadSeparatesReplicas(t *testing.T) {
	f := newFixture(t, res(4000, 400), res(2000, 200), res(3000, 300))
	f.submit(4, res(500, 50), cluster.Spread)
	f.requirePlan("1.0->w1", "1.1->w3", "1.2->w2", "1.3->w1")
}

func TestBothDimensionsMustFit(t *testing.T) {
	f := newFixture(t, res(4000, 50), res(500, 400))
	f.submit(1, res(1000, 100), cluster.BestFit)
	f.requirePlan()
	f.submit(1, res(1000, 50), cluster.BestFit)
	f.submit(1, res(500, 400), cluster.BestFit)
	f.requirePlan("2.0->w1", "3.0->w2")
}

func TestLargeTaskDoesNotBlockSmallOnes(t *testing.T) {
	f := newFixture(t, res(1000, 100))
	f.submit(2, res(2000, 100), cluster.BestFit)
	f.submit(1, res(100, 10), cluster.BestFit)
	f.requirePlan("2.0->w1")
}

func TestLimitAndDeadWorkers(t *testing.T) {
	f := newFixture(t, res(1000, 100), res(1000, 100))
	f.apply(cluster.Command{Lost: &cluster.Lost{Worker: "w1", Incarnation: 1}})
	f.submit(5, res(300, 10), cluster.BestFit)
	if got := f.plan(2); len(got) != 2 {
		t.Errorf("plan with limit 2 = %v", got)
	}
	f.requirePlan("1.2->w2") // room for three in total, and none on the dead worker
}

// A request without a place must not make the planner give up on an equal one that is
// less demanding, nor the other way around.
func TestMortalTasksGoToWorkersWithWatchdog(t *testing.T) {
	size := cluster.Resources{CPUMilli: 10, MemoryBytes: 10}
	f := newFixture(t, cluster.Resources{CPUMilli: 20, MemoryBytes: 20})
	submit := func(timeout time.Duration) {
		session := f.apply(cluster.Command{OpenSession: true})
		f.apply(cluster.Command{Session: session, Seq: 1, Submit: &cluster.JobSpec{
			Name: "job", Command: []string{"x"}, Replicas: 1, Resources: size, Strategy: cluster.BestFit, DisconnectTimeout: timeout,
		}})
	}
	submit(time.Second)
	submit(0)
	if got, want := f.plan(10), []string{"2.0->w1"}; !slices.Equal(got, want) {
		t.Fatalf("plan = %v, want %v", got, want)
	}
	f.apply(cluster.Command{Register: &cluster.Registration{Worker: "w2", Capacity: size, Watchdog: true}})
	if got, want := f.plan(10), []string{"1.0->w2"}; !slices.Equal(got, want) {
		t.Errorf("plan = %v, want %v", got, want)
	}
}
