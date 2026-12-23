package cluster

import (
	"bytes"
	"fmt"
	"testing"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// fixture applies commands at consecutive log indexes.
type fixture struct {
	t *testing.T
	m *Machine
	i raft.Index
}

func newFixture(t *testing.T) *fixture { return &fixture{t: t, m: NewMachine()} }

func (f *fixture) apply(c Command) Result {
	f.i++
	return f.m.Apply(raft.Entry{Index: f.i, Data: c.Encode()}).(Result)
}

func (f *fixture) must(c Command) uint64 {
	f.t.Helper()
	res := f.apply(c)
	if res.Err != "" {
		f.t.Fatalf("%s: %v", c.Encode(), res.Err)
	}
	return res.ID
}

func (f *fixture) worker(name string, cpu int64) uint64 {
	f.t.Helper()
	return f.must(Command{Register: &Registration{Worker: name, Capacity: Resources{cpu, 1000}}})
}

// submit uses a new session for every job.
func (f *fixture) submit(spec JobSpec) JobID {
	f.t.Helper()
	session := f.must(Command{OpenSession: true})
	return JobID(f.must(Command{Session: session, Seq: 1, Submit: &spec}))
}

func (f *fixture) stop(id JobID) {
	f.t.Helper()
	session := f.must(Command{OpenSession: true})
	f.must(Command{Session: session, Seq: 1, Stop: id})
}

func (f *fixture) task(id TaskID) Task { return f.m.state.jobs[id.Job].Tasks[id.Index] }

func (f *fixture) requireState(id TaskID, want TaskState, epoch uint64) {
	f.t.Helper()
	if got := f.task(id); got.State != want || got.Epoch != epoch {
		f.t.Fatalf("task %v is %s in epoch %d, want %s in epoch %d", id, got.State, got.Epoch, want, epoch)
	}
}

func spec(name string, cpu int64, replicas int) JobSpec {
	return JobSpec{Name: name, Command: []string{"x"}, Replicas: replicas, Resources: Resources{cpu, 1}, Strategy: BestFit}
}

func place(id TaskID, worker string, incarnation uint64) Command {
	return Command{Place: []Placement{{Task: id, Worker: worker, Incarnation: incarnation}}}
}

func exited(worker string, incarnation uint64, id TaskID, epoch uint64, code int) Command {
	return Command{Report: &WorkerReport{Worker: worker, Incarnation: incarnation, Tasks: []TaskReport{{id, epoch, &Exit{Code: code}}}}}
}

// Two leaders can plan the same free space. Whichever plan commits second must
// not take effect.
func TestPlaceChecksCapacityWhenApplied(t *testing.T) {
	f := newFixture(t)
	w := f.worker("a", 1000)
	first, second := f.submit(spec("first", 600, 1)), f.submit(spec("second", 600, 1))
	f.apply(place(TaskID{first, 0}, "a", w))
	f.apply(place(TaskID{second, 0}, "a", w))
	f.requireState(TaskID{first, 0}, Assigned, 1)
	f.requireState(TaskID{second, 0}, Pending, 0)

	f.apply(exited("a", w, TaskID{first, 0}, 1, 0))
	f.apply(place(TaskID{second, 0}, "a", w))
	f.requireState(TaskID{second, 0}, Assigned, 1)
}

func TestPlaceIgnoresPlacedTasksAndGoneWorkers(t *testing.T) {
	f := newFixture(t)
	a, b := f.worker("a", 1000), f.worker("b", 1000)
	id := TaskID{f.submit(spec("job", 100, 1)), 0}
	f.apply(place(id, "a", a-1)) // an incarnation that does not exist
	f.requireState(id, Pending, 0)
	f.apply(place(id, "a", a))
	f.apply(place(id, "b", b)) // the plan of another leader
	if got := f.task(id); got.Worker != "a" || got.Epoch != 1 {
		t.Fatalf("task moved: %+v", got)
	}
	f.apply(Command{Lost: &Lost{"a", a}})
	f.apply(place(id, "a", a))
	f.requireState(id, Pending, 1)
}

// A worker that was only cut off comes back with results of an old assignment.
func TestStaleReportsAreIgnored(t *testing.T) {
	f := newFixture(t)
	a, b := f.worker("a", 1000), f.worker("b", 1000)
	id := TaskID{f.submit(spec("job", 100, 1)), 0}
	f.apply(place(id, "a", a))
	f.apply(Command{Lost: &Lost{"a", a}})
	f.requireState(id, Pending, 1)
	f.apply(exited("a", a, id, 1, 0)) // while the task waits
	f.requireState(id, Pending, 1)
	f.apply(place(id, "b", b))
	f.apply(exited("a", a, id, 1, 0)) // while it runs elsewhere
	f.requireState(id, Assigned, 2)

	// The same worker, registered again, reports with a new incarnation but the
	// old epoch after the task was placed there once more.
	f.apply(Command{Lost: &Lost{"b", b}})
	a = f.worker("a", 1000)
	f.apply(place(id, "a", a))
	f.apply(exited("a", a, id, 1, 0))
	f.requireState(id, Assigned, 3)
	f.apply(exited("a", a, id, 3, 0))
	f.requireState(id, Succeeded, 3)
}

func TestLostAppliesOnlyToItsIncarnation(t *testing.T) {
	f := newFixture(t)
	old := f.worker("a", 1000)
	current := f.worker("a", 1000)
	id := TaskID{f.submit(spec("job", 100, 1)), 0}
	f.apply(place(id, "a", current))
	f.apply(Command{Lost: &Lost{"a", old}})
	f.requireState(id, Assigned, 1)
	f.worker("a", 1000) // the agent restarted, so its processes are gone
	f.requireState(id, Pending, 1)
}

func TestRetries(t *testing.T) {
	f := newFixture(t)
	w := f.worker("a", 1000)
	s := spec("job", 100, 1)
	s.MaxRetries = 1
	id := TaskID{f.submit(s), 0}
	f.apply(place(id, "a", w))
	f.apply(exited("a", w, id, 1, 3))
	f.requireState(id, Pending, 1)
	f.apply(place(id, "a", w))
	f.apply(exited("a", w, id, 1, 3)) // a repeated report must not count twice
	f.requireState(id, Assigned, 2)
	f.apply(exited("a", w, id, 2, 3))
	f.requireState(id, Failed, 2)
	if got := f.m.state.jobs[id.Job].Summary(); got != "failed" {
		t.Errorf("summary = %q", got)
	}
}

// A stopped task must hold its resources until the process is known to be gone.
func TestStopKeepsResourcesUntilExit(t *testing.T) {
	f := newFixture(t)
	w := f.worker("a", 1000)
	job := f.submit(spec("job", 600, 2))
	running, waiting := TaskID{job, 0}, TaskID{job, 1}
	f.apply(place(running, "a", w))
	f.stop(job)
	f.requireState(waiting, Stopped, 0)
	f.requireState(running, Assigned, 1)
	if as := f.m.state.Assignments("a", w); len(as.Tasks) != 1 || !as.Tasks[0].Stop {
		t.Fatalf("assignments = %+v, want one to stop", as)
	}
	next := TaskID{f.submit(spec("next", 600, 1)), 0}
	f.apply(place(next, "a", w))
	f.requireState(next, Pending, 0)

	f.apply(exited("a", w, running, 1, 0))
	f.requireState(running, Stopped, 1)
	f.apply(place(next, "a", w))
	f.requireState(next, Assigned, 1)
	if got := f.m.state.jobs[job].Summary(); got != "stopped" {
		t.Errorf("summary = %q", got)
	}
}

func TestStopOnLostWorkerDoesNotReschedule(t *testing.T) {
	f := newFixture(t)
	w := f.worker("a", 1000)
	id := TaskID{f.submit(spec("job", 100, 1)), 0}
	f.apply(place(id, "a", w))
	f.stop(id.Job)
	f.apply(Command{Lost: &Lost{"a", w}})
	f.requireState(id, Stopped, 1)
}

func TestSessionsApplyOnce(t *testing.T) {
	f := newFixture(t)
	session := f.must(Command{OpenSession: true})
	job := spec("job", 100, 1)
	submit := Command{Session: session, Seq: 1, Submit: &job}
	id := f.must(submit)
	if again := f.must(submit); again != id || len(f.m.state.jobs) != 1 {
		t.Fatalf("retry returned job %d and left %d jobs, want job %d and 1", again, len(f.m.state.jobs), id)
	}
	// Errors are remembered as well.
	stop := Command{Session: session, Seq: 2, Stop: 99}
	for range 2 {
		if res := f.apply(stop); res.Err != ErrNoSuchJob {
			t.Errorf("stop of an unknown job: %+v", res)
		}
	}
	// A delayed copy of request 1 arrives after request 2.
	if res := f.apply(submit); res.Err != ErrOutOfOrder || len(f.m.state.jobs) != 1 {
		t.Errorf("old request: %+v with %d jobs", res, len(f.m.state.jobs))
	}
	if res := f.apply(Command{Session: 12345, Seq: 1, Submit: &job}); res.Err != ErrSessionExpired {
		t.Errorf("unknown session: %+v", res)
	}
}

func TestLeastRecentlyUsedSessionExpires(t *testing.T) {
	f := newFixture(t)
	job := spec("job", 100, 1)
	kept, idle := f.must(Command{OpenSession: true}), f.must(Command{OpenSession: true})
	f.must(Command{Session: kept, Seq: 1, Submit: &job})
	for range maxSessions - 1 {
		f.must(Command{OpenSession: true})
	}
	if len(f.m.state.sessions) != maxSessions {
		t.Fatalf("%d sessions, want %d", len(f.m.state.sessions), maxSessions)
	}
	if res := f.apply(Command{Session: idle, Seq: 1, Submit: &job}); res.Err != ErrSessionExpired {
		t.Errorf("idle session: %+v", res)
	}
	f.must(Command{Session: kept, Seq: 1, Submit: &job})
	if len(f.m.state.jobs) != 1 {
		t.Errorf("%d jobs, want 1", len(f.m.state.jobs))
	}
}

func TestOldFinishedJobsAreForgotten(t *testing.T) {
	f := newFixture(t)
	live := f.submit(spec("live", 100, 1))
	session := f.must(Command{OpenSession: true})
	for i := range maxFinishedJobs + 5 {
		job := spec(fmt.Sprint(i), 100, 1)
		id := f.must(Command{Session: session, Seq: uint64(2*i + 1), Submit: &job})
		f.must(Command{Session: session, Seq: uint64(2*i + 2), Stop: JobID(id)})
	}
	if got := len(f.m.state.jobs); got != maxFinishedJobs+1 {
		t.Errorf("%d jobs kept, want %d", got, maxFinishedJobs+1)
	}
	if f.m.state.jobs[live] == nil {
		t.Error("the unfinished job was forgotten")
	}
}

// Whatever the log contains, replicas must agree on it and go on.
func TestInvalidCommandsAreRejected(t *testing.T) {
	f := newFixture(t)
	f.i++
	if res := f.m.Apply(raft.Entry{Index: f.i, Data: []byte("hello")}).(Result); res.Err != ErrUndecodable {
		t.Errorf("garbage: %+v", res)
	}
	session := f.must(Command{OpenSession: true})
	bad := spec("job", 0, 1)
	if res := f.apply(Command{Session: session, Seq: 1, Submit: &bad}); res.Err == "" {
		t.Error("a job without cpu was accepted")
	}
	if res := f.apply(Command{Register: &Registration{Worker: "a/b", Capacity: Resources{1, 1}}}); res.Err != ErrBadWorker {
		t.Errorf("bad worker name: %+v", res)
	}
	w := f.worker("a", 1000)
	for _, id := range []TaskID{{7, 0}, {0, -1}} {
		f.apply(place(id, "a", w))
		f.apply(exited("a", w, id, 1, 0))
	}
	job := f.submit(spec("job", 100, 1))
	f.apply(place(TaskID{job, 5}, "a", w))
	f.apply(exited("a", w, TaskID{job, 5}, 1, 0))
	f.requireState(TaskID{job, 0}, Pending, 0)
}

// Whoever waits for news about a worker looks only at AssignmentsChanged.
func TestAssignmentsChanged(t *testing.T) {
	f := newFixture(t)
	a, b := f.worker("a", 1000), f.worker("b", 1000)
	id := f.submit(spec("job", 300, 2))
	task := TaskID{id, 0}
	changed := func(worker string) bool {
		return f.m.state.AssignmentsChanged(worker) == f.m.state.Version()
	}
	for _, step := range []struct {
		name string
		do   func()
		want bool
	}{
		{"placement", func() { f.apply(place(task, "a", a)) }, true},
		{"placement elsewhere", func() { f.apply(place(TaskID{id, 1}, "b", b)) }, false},
		{"stop", func() { f.stop(id) }, true},
		{"exit", func() { f.apply(exited("a", a, task, 1, 0)) }, true},
		{"renewal", func() { f.apply(Command{Renew: []Renewal{{"a", a, 5}}}) }, true},
		{"old renewal", func() { f.apply(Command{Renew: []Renewal{{"a", a, 4}}}) }, false},
		{"nothing", func() { f.apply(Command{}) }, false},
		{"loss", func() { f.apply(Command{Lost: &Lost{"a", a}}) }, true},
		{"registration", func() { f.worker("a", 1000) }, true},
	} {
		if step.do(); changed("a") != step.want {
			t.Errorf("%s: changed = %v, want %v", step.name, !step.want, step.want)
		}
	}
}

// A replica that starts from a snapshot must continue exactly like one that
// applied every command itself, including the memory of past requests.
func TestRestoredStateContinuesAlike(t *testing.T) {
	f := newFixture(t)
	a, b := f.worker("a", 1000), f.worker("b", 1000)
	job := spec("job", 300, 5)
	session := f.must(Command{OpenSession: true})
	submit := Command{Session: session, Seq: 1, Submit: &job}
	id := JobID(f.must(submit))
	f.apply(place(TaskID{id, 0}, "a", a))
	f.apply(place(TaskID{id, 1}, "a", a))
	f.apply(place(TaskID{id, 2}, "b", b))
	f.apply(exited("a", a, TaskID{id, 0}, 1, 0))
	f.stop(f.submit(spec("other", 1, 1)))
	c := f.must(Command{Register: &Registration{Worker: "c", Capacity: Resources{1000, 1000}, Watchdog: true}})
	gone, held := TaskID{f.submit(mortal(1)), 0}, TaskID{f.submit(mortal(1)), 0}
	f.apply(place(gone, "c", c))
	f.apply(Command{Renew: []Renewal{{"c", c, 5}}})
	f.apply(Command{Lost: &Lost{"c", c}})
	c = f.must(Command{Register: &Registration{Worker: "c", Capacity: Resources{1000, 1000}, Watchdog: true}})
	f.apply(place(held, "c", c))
	f.apply(Command{Renew: []Renewal{{"c", c, 9}}})
	f.apply(Command{Lost: &Lost{"b", b}})

	restored := &fixture{t: t, m: NewMachine(), i: f.i}
	if err := restored.m.Restore(f.m.Snapshot()); err != nil {
		t.Fatal(err)
	}
	for step, c := range []Command{
		{},
		submit,
		place(TaskID{id, 2}, "a", a),
		place(TaskID{id, 3}, "a", a),
		place(TaskID{id, 4}, "a", a), // no room
		exited("a", a, TaskID{id, 1}, 1, 1),
		{Session: session, Seq: 2, Stop: id},
		{Register: &Registration{Worker: "a", Capacity: Resources{1, 1}}},
		{Renew: []Renewal{{"c", c, 8}}}, // older than what the snapshot contains
		{Dead: []Execution{{gone, 1}}},
		place(gone, "c", c),
	} {
		if x, y := f.apply(c), restored.apply(c); x != y {
			t.Errorf("step %d: results %+v and %+v", step, x, y)
		}
		if x, y := f.m.Snapshot(), restored.m.Snapshot(); !bytes.Equal(x, y) {
			t.Fatalf("step %d: states differ:\n%s\n%s", step, x, y)
		}
	}
	if err := restored.m.Restore([]byte("{")); err == nil {
		t.Error("a broken snapshot was accepted")
	}
}

func TestEncodeIsDeterministic(t *testing.T) {
	build := func() []byte {
		f := newFixture(t)
		for i := range 20 {
			w := f.worker(fmt.Sprintf("w%d", i), 1000)
			f.apply(place(TaskID{f.submit(spec("job", 100, 3)), 1}, fmt.Sprintf("w%d", i), w))
		}
		return f.m.state.Encode()
	}
	if !bytes.Equal(build(), build()) {
		t.Error("two equal states have different encodings")
	}
}

// mortal is a job whose tasks die when their worker is cut off.
func mortal(replicas int) JobSpec {
	s := spec("mortal", 100, replicas)
	s.DisconnectTimeout = time.Second
	return s
}

func (f *fixture) watchdogWorker(name string, previous uint64) uint64 {
	f.t.Helper()
	return f.must(Command{Register: &Registration{Worker: name, Capacity: Resources{1000, 1000}, Watchdog: true, Previous: previous}})
}

// The old process may be alive for as long as nobody says that it is dead.
func TestMortalTaskIsNotReplacedBeforeItIsDead(t *testing.T) {
	f := newFixture(t)
	a, b := f.watchdogWorker("a", 0), f.watchdogWorker("b", 0)
	job := f.submit(mortal(2))
	id, stopped := TaskID{job, 0}, TaskID{f.submit(mortal(1)), 0}
	f.apply(place(id, "a", a))
	f.apply(place(stopped, "a", a))
	f.apply(Command{Lost: &Lost{"a", a}})
	f.requireState(id, Unreachable, 1)
	f.apply(place(id, "b", b))
	f.apply(exited("a", a, id, 1, 0)) // too late, like for any lost worker
	f.requireState(id, Unreachable, 1)
	f.stop(stopped.Job) // it is not stopped as long as it may run
	f.requireState(stopped, Unreachable, 1)

	f.apply(Command{Dead: []Execution{{id, 2}, {TaskID{job, 1}, 0}, {TaskID{99, 0}, 1}}}) // about something else
	f.requireState(id, Unreachable, 1)
	f.apply(Command{Dead: []Execution{{id, 1}, {stopped, 1}}})
	f.requireState(id, Pending, 1)
	f.requireState(stopped, Stopped, 1)
	f.apply(place(id, "b", b))
	f.requireState(id, Assigned, 2)
	f.apply(Command{Dead: []Execution{{id, 1}}}) // repeated by another leader
	f.requireState(id, Assigned, 2)
	if got := f.task(id); got.Lost != 1 || got.Failures != 0 {
		t.Errorf("task = %+v, want it lost once", got)
	}
}

// Only the agent that ran a task can prove that it is gone. The name of the worker
// proves nothing, because another machine may have taken it.
func TestRegistrationProvesDeathOnlyOfItsPreviousIncarnation(t *testing.T) {
	f := newFixture(t)
	a := f.watchdogWorker("a", 0)
	id := TaskID{f.submit(mortal(1)), 0}
	f.apply(place(id, "a", a))
	f.watchdogWorker("a", 0) // replaces the incarnation that is alive
	f.requireState(id, Unreachable, 1)
	f.watchdogWorker("b", a)
	f.requireState(id, Unreachable, 1)
	f.watchdogWorker("a", a)
	f.requireState(id, Pending, 1)
}

func TestLeaseIsRenewedOnlyForValidIncarnations(t *testing.T) {
	f := newFixture(t)
	a := f.watchdogWorker("a", 0)
	renewed := func() time.Duration { return f.m.state.workers["a"].Renewed }
	f.apply(Command{Renew: []Renewal{{"a", a, 7}, {"nobody", 1, 1}}})
	f.apply(Command{Renew: []Renewal{{"a", a, 6}, {"a", a + 1, 9}}})
	if renewed() != 7 {
		t.Errorf("renewed = %d, want 7", renewed())
	}
	f.apply(Command{Lost: &Lost{"a", a}})
	f.apply(Command{Renew: []Renewal{{"a", a, 8}}})
	if renewed() != 7 {
		t.Errorf("the lease of a lost worker was renewed to %d", renewed())
	}
}

// The task did nothing wrong, so this must not use up its retries.
func TestDisconnectedExitIsNotAFailure(t *testing.T) {
	f := newFixture(t)
	a := f.watchdogWorker("a", 0)
	id := TaskID{f.submit(mortal(1)), 0}
	f.apply(place(id, "a", a))
	f.apply(Command{Report: &WorkerReport{Worker: "a", Incarnation: a, Tasks: []TaskReport{{id, 1, &Exit{Code: -1, Disconnected: true}}}}})
	f.requireState(id, Pending, 1)
	if got := f.task(id); got.Lost != 1 || got.Failures != 0 {
		t.Errorf("task = %+v, want it lost once", got)
	}
}

func TestMortalTasksNeedAWatchdog(t *testing.T) {
	f := newFixture(t)
	w := f.worker("plain", 1000)
	id := TaskID{f.submit(mortal(1)), 0}
	f.apply(place(id, "plain", w))
	f.requireState(id, Pending, 0)
}

func TestDisconnectTimeoutLimits(t *testing.T) {
	for d, ok := range map[time.Duration]bool{0: true, -1: false, 1: false, time.Second: true, 24 * time.Hour: true, 25 * time.Hour: false} {
		s := mortal(1)
		s.DisconnectTimeout = d
		if err := s.Validate(); (err == nil) != ok {
			t.Errorf("timeout %v: %v", d, err)
		}
	}
	s := mortal(1)
	if s.DisconnectTimeout = 100 * time.Second; s.DeadAfter() != 101*time.Second+KillMargin {
		t.Errorf("DeadAfter = %v", s.DeadAfter())
	}
}
