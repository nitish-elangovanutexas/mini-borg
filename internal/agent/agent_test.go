package agent

import (
	"fmt"
	"slices"
	"testing"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

type recorder struct{ calls []string }

func (r *recorder) Start(k Key, _ cluster.JobSpec) {
	r.calls = append(r.calls, fmt.Sprintf("start %v/%d", k.Task, k.Epoch))
}
func (r *recorder) Stop(k Key) { r.calls = append(r.calls, fmt.Sprintf("stop %v/%d", k.Task, k.Epoch)) }

func (r *recorder) require(t *testing.T, want ...string) {
	t.Helper()
	if !slices.Equal(r.calls, want) {
		t.Fatalf("calls = %v, want %v", r.calls, want)
	}
	r.calls = nil
}

func key(job, epoch int) Key {
	return Key{Task: cluster.TaskID{Job: cluster.JobID(job)}, Epoch: uint64(epoch)}
}

func assignments(incarnation, version uint64, keys ...Key) cluster.Assignments {
	as := cluster.Assignments{Worker: "a", Incarnation: incarnation, Version: version}
	for _, k := range keys {
		as.Tasks = append(as.Tasks, cluster.Assignment{Task: k.Task, Epoch: k.Epoch})
	}
	return as
}

func registered(t *testing.T) (*Agent, *recorder) {
	t.Helper()
	r := &recorder{}
	a := New("a", r)
	if !a.NeedsRegistration() {
		t.Fatal("a new agent does not want to register")
	}
	a.Registered(10)
	return a, r
}

func TestRunsAndReports(t *testing.T) {
	a, r := registered(t)
	a.Handle(assignments(10, 11, key(1, 1)))
	a.Handle(assignments(10, 11, key(1, 1))) // a repeated message changes nothing
	r.require(t, "start 1.0/1")
	a.Exited(key(1, 1), cluster.Exit{Code: 3})
	report, ok := a.Report()
	if !ok || len(report.Tasks) != 1 || report.Tasks[0].Exit == nil || report.Tasks[0].Exit.Code != 3 {
		t.Fatalf("report = %+v, %v", report, ok)
	}
	// Until the exit is recorded, the assignment stays in the answers.
	a.Handle(assignments(10, 12, key(1, 1)))
	r.require(t)
	a.Handle(assignments(10, 13))
	if report, _ := a.Report(); len(report.Tasks) != 0 {
		t.Errorf("a recorded exit is still reported: %+v", report)
	}
}

// A deposed leader still answers from its old state.
func TestIgnoresOldVersions(t *testing.T) {
	a, r := registered(t)
	a.Handle(assignments(10, 20, key(1, 1)))
	a.Exited(key(1, 1), cluster.Exit{})
	a.Handle(assignments(10, 30))
	r.require(t, "start 1.0/1")
	a.Handle(assignments(10, 20, key(1, 1)))
	r.require(t)

	// A state from before the registration does not know this incarnation.
	b, _ := registered(t)
	b.Handle(cluster.Assignments{Worker: "a", Incarnation: 10, Version: 9, Fenced: true})
	if b.Incarnation() != 10 {
		t.Error("fenced by a state older than the registration")
	}
}

func TestIgnoresOtherIncarnations(t *testing.T) {
	a, r := registered(t)
	a.Handle(assignments(9, 50, key(1, 1)))
	r.require(t)
	other := assignments(10, 50, key(1, 1))
	other.Worker = "b"
	a.Handle(other)
	r.require(t)
}

func TestStopsAreReported(t *testing.T) {
	a, r := registered(t)
	as := assignments(10, 11, key(1, 1), key(2, 1))
	a.Handle(assignments(10, 11, key(1, 1)))
	r.require(t, "start 1.0/1")
	as.Version, as.Tasks[0].Stop, as.Tasks[1].Stop = 12, true, true
	a.Handle(as)
	a.Handle(as)
	r.require(t, "stop 1.0/1") // once, and the second task never starts
	report, _ := a.Report()
	if len(report.Tasks) != 2 || report.Tasks[0].Exit != nil || report.Tasks[1].Exit == nil {
		t.Errorf("report = %+v, want only the second task to have ended", report)
	}
}

// While an old process runs, its resources are in use. Registering would tell the
// control plane that they are free.
func TestFencedAgentStopsEverythingBeforeRegistering(t *testing.T) {
	a, r := registered(t)
	a.Handle(assignments(10, 11, key(1, 1), key(2, 1)))
	a.Exited(key(2, 1), cluster.Exit{})
	a.Handle(cluster.Assignments{Worker: "a", Incarnation: 10, Version: 12, Fenced: true})
	r.require(t, "start 1.0/1", "start 2.0/1", "stop 1.0/1")
	if _, ok := a.Report(); ok || a.NeedsRegistration() {
		t.Fatal("the agent acts as if it were done while a process still runs")
	}
	a.Registered(11) // a late answer to an old request
	if a.Incarnation() != 0 {
		t.Fatal("accepted a registration while a process still runs")
	}
	a.Exited(key(1, 1), cluster.Exit{Code: -1})
	if !a.NeedsRegistration() {
		t.Fatal("does not register after everything ended")
	}
	a.Registered(20)
	a.Handle(assignments(20, 21, key(1, 2)))
	r.require(t, "start 1.0/2")
}
