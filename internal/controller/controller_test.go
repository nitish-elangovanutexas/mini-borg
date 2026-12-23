package controller

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// fixture commits proposals only when the test says so.
type fixture struct {
	t        *testing.T
	m        *cluster.Machine
	c        *Controller
	now      time.Time
	term     raft.Term
	index    raft.Index
	proposed []cluster.Command
	done     []func()
}

func newFixture(t *testing.T) *fixture {
	f := &fixture{t: t, m: cluster.NewMachine(), now: time.Unix(1000, 0), term: 1}
	f.c = New(f.m, time.Second, func(c cluster.Command, done func()) {
		f.proposed, f.done = append(f.proposed, c), append(f.done, done)
	})
	return f
}

func (f *fixture) apply(c cluster.Command) uint64 {
	f.index++
	return f.m.Apply(raft.Entry{Index: f.index, Data: c.Encode()}).(cluster.Result).ID
}

func (f *fixture) commitAll() {
	commands, done := f.proposed, f.done
	f.proposed, f.done = nil, nil
	for i, c := range commands {
		f.apply(c)
		done[i]()
	}
}

func (f *fixture) step(after time.Duration) {
	f.now = f.now.Add(after)
	f.c.Step(f.now, raft.Status{Role: raft.Leader, Term: f.term})
}

func (f *fixture) submit(replicas int) {
	session := f.apply(cluster.Command{OpenSession: true})
	f.apply(cluster.Command{Session: session, Seq: 1, Submit: &cluster.JobSpec{
		Name: "job", Command: []string{"x"}, Replicas: replicas,
		Resources: cluster.Resources{CPUMilli: 1, MemoryBytes: 1}, Strategy: cluster.BestFit,
	}})
}

func (f *fixture) register(name string) uint64 {
	return f.apply(cluster.Command{Register: &cluster.Registration{
		Worker: name, Capacity: cluster.Resources{CPUMilli: 1000, MemoryBytes: 1000},
	}})
}

func (f *fixture) lost() []string {
	var out []string
	for _, c := range f.proposed {
		if c.Lost != nil {
			out = append(out, c.Lost.Worker)
		}
	}
	return out
}

func TestOnlyLeaderActs(t *testing.T) {
	f := newFixture(t)
	w := f.register("a")
	f.submit(1)
	f.c.Step(f.now, raft.Status{Role: raft.Follower, Term: 1})
	f.c.Heartbeat(f.now, cluster.WorkerReport{Worker: "a", Incarnation: w})
	if len(f.proposed) != 0 {
		t.Errorf("a follower proposed %+v", f.proposed)
	}
}

func TestPlacesEachTaskOnce(t *testing.T) {
	f := newFixture(t)
	f.register("a")
	f.submit(1)
	f.step(0)
	f.step(StepInterval)
	if len(f.proposed) != 1 || len(f.proposed[0].Place) != 1 {
		t.Fatalf("proposed %+v, want one placement", f.proposed)
	}
	f.commitAll()
	f.submit(1)
	f.step(StepInterval)
	if len(f.proposed) != 1 {
		t.Errorf("after the first plan committed: proposed %+v, want one placement", f.proposed)
	}
}

// A plan proposed in an earlier term may never be answered. It must not block
// planning in a later one, and a late answer must not unblock it too early.
func TestPlansAgainInNewTerm(t *testing.T) {
	f := newFixture(t)
	f.register("a")
	f.submit(1)
	f.step(0)
	f.term++
	f.step(StepInterval)
	if len(f.proposed) != 2 {
		t.Fatalf("proposed %+v, want a new plan in the new term", f.proposed)
	}
	f.done[0]()
	f.step(StepInterval)
	if len(f.proposed) != 2 {
		t.Error("the answer to an old plan allowed a third one")
	}
}

func TestDeclaresSilentWorkerLost(t *testing.T) {
	f := newFixture(t)
	a, _ := f.register("a"), f.register("b")
	f.step(0)
	for range 9 {
		f.step(StepInterval)
		f.c.Heartbeat(f.now, cluster.WorkerReport{Worker: "a", Incarnation: a})
	}
	if got := f.lost(); len(got) != 0 {
		t.Fatalf("%v declared lost before the timeout", got)
	}
	f.step(StepInterval)
	f.step(StepInterval) // must not propose it again
	if got := f.lost(); !slices.Equal(got, []string{"b"}) {
		t.Errorf("lost = %v, want [b]", got)
	}
}

func TestNewLeaderGivesWorkersTime(t *testing.T) {
	f := newFixture(t)
	f.register("a")
	f.step(0)
	f.c.Step(f.now, raft.Status{Role: raft.Follower, Term: 2})
	f.term = 3
	f.step(time.Hour)
	f.step(StepInterval)
	if got := f.lost(); len(got) != 0 {
		t.Errorf("new leader declared %v lost at once", got)
	}
}

// If the leader itself was stopped for a while, silence proves nothing.
func TestStalledLeaderDoesNotBlameWorkers(t *testing.T) {
	f := newFixture(t)
	f.register("a")
	f.step(0)
	f.step(time.Hour)
	if got := f.lost(); len(got) != 0 {
		t.Fatalf("%v declared lost after the leader's own stall", got)
	}
	for range 10 {
		f.step(StepInterval)
	}
	if got := f.lost(); !slices.Equal(got, []string{"a"}) {
		t.Errorf("lost = %v, want [a] once it stays silent", got)
	}
}

func TestHeartbeatProposesOnlyNews(t *testing.T) {
	f := newFixture(t)
	w := f.register("a")
	f.submit(maxTaskReports + 1)
	f.step(0)
	f.commitAll()

	r := cluster.WorkerReport{Worker: "a", Incarnation: w}
	for i := range maxTaskReports + 1 {
		r.Tasks = append(r.Tasks, cluster.TaskReport{Task: cluster.TaskID{Job: 1, Index: i}, Epoch: 1})
	}
	f.c.Heartbeat(f.now, r)
	f.c.Heartbeat(f.now, r)
	if len(f.proposed) != 2 { // split by size, not repeated
		t.Fatalf("%d proposals, want 2", len(f.proposed))
	}
	f.commitAll()
	f.c.Heartbeat(f.now, r)
	if len(f.proposed) != 0 {
		t.Errorf("proposed %+v although nothing changed", f.proposed)
	}
	r.Tasks[0].Exit = &cluster.Exit{}
	f.c.Heartbeat(f.now, r)
	if len(f.proposed) != 1 || len(f.proposed[0].Report.Tasks) != 1 {
		t.Errorf("proposed %+v, want the one exit", f.proposed)
	}
}

// The batch limits exist to respect node.MaxCommandSize.
func TestCommandsStaySmall(t *testing.T) {
	const limit = 32 << 10 // node.MaxCommandSize
	name := fmt.Sprintf("%0100d", 0)
	var place cluster.Command
	for range maxPlacements {
		place.Place = append(place.Place, cluster.Placement{
			Task: cluster.TaskID{Job: 1 << 60, Index: cluster.MaxReplicas}, Worker: name, Incarnation: 1 << 60,
		})
	}
	report := cluster.WorkerReport{Worker: name, Incarnation: 1 << 60}
	for range maxTaskReports {
		report.Tasks = append(report.Tasks, cluster.TaskReport{
			Task: cluster.TaskID{Job: 1 << 60, Index: cluster.MaxReplicas}, Epoch: 1 << 60,
			Exit: &cluster.Exit{Code: -1, Reason: string(make([]byte, cluster.MaxReasonBytes))},
		})
	}
	for what, c := range map[string]cluster.Command{"place": place, "report": {Report: &report}} {
		if n := len(c.Encode()); n > limit {
			t.Errorf("%s command has %d bytes, limit %d", what, n, limit)
		}
	}
}
