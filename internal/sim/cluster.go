package sim

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/controller"
	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

const (
	heartbeatEvery = 200 * ms
	stepEvery      = 100 * ms
	userTimeout    = 700 * ms
)

// clusterWorkload runs the scheduler on the simulated nodes, together with
// workers and users. The state machine, the controller and the worker agent are
// the production code. Processes, and the time they take, are simulated.
type clusterWorkload struct {
	w       *World
	workers []*simWorker
	users   []*user
	// workerFaults enables crashes of workers and of their links.
	workerFaults bool
	// racks replaces partitions between nodes by a rack that is cut off for seconds:
	// a node, often the leader, together with some of the workers.
	racks bool
	// workerTimeout is the control plane's. The shorter it is, the more of a lost
	// worker's lease is left.
	workerTimeout int64
	// mortal is the share of jobs with a DisconnectTimeout.
	mortal float64

	// truth applies every committed command once, as soon as any node does. The
	// invariants are checked against it.
	truth     *cluster.Machine
	assigned  map[agent.Key]assignment // every assignment ever committed
	processes map[agent.Key]*process   // every process ever started
	submitted map[string]cluster.JobID // every job ever applied, by its unique name
	answered  []cluster.JobID          // by order of the answers to users
	work      map[string]workerView    // what each worker should do, after the latest command

	// isSettled caches settled, which is asked after every event. Whatever could
	// change the answer sets unsure.
	isSettled, unsure bool
}

type workerView struct {
	changed     uint64
	assignments cluster.Assignments
}

type assignment struct {
	worker      string
	incarnation uint64
}

func newClusterWorkload(w *World) workload {
	racks := w.rng.IntN(4) == 0
	if racks {
		// Nothing else goes wrong with nodes and links. Every change of leader starts the
		// wait for the death of a task again, and shorter faults end before that wait.
		w.opts.Partitions, w.opts.Crashes, w.opts.Churn, w.opts.ElectionCrash = false, false, 0, 0
		w.opts.Chaos *= 2
	}
	return &clusterWorkload{
		w:            w,
		racks:        racks,
		workerFaults: racks || w.rng.IntN(4) != 0,

		workerTimeout: []int64{500 * ms, second}[w.rng.IntN(2)],
		mortal:        []float64{0, 0.3, 1}[w.rng.IntN(3)],

		truth:     cluster.NewMachine(),
		assigned:  map[agent.Key]assignment{},
		processes: map[agent.Key]*process{},
		work:      map[string]workerView{},
		submitted: map[string]cluster.JobID{},
		unsure:    true,
	}
}

func (l *clusterWorkload) start() {
	for i := range 2 + l.w.rng.IntN(4) {
		sw := &simWorker{
			l:         l,
			name:      fmt.Sprintf("w%d", i+1),
			capacity:  cluster.Resources{CPUMilli: 1000 * (1 + l.w.rng.Int64N(4)), MemoryBytes: 100 * (2 + l.w.rng.Int64N(7))},
			cutTo:     make([]bool, l.w.opts.Nodes),
			cutFrom:   make([]bool, l.w.opts.Nodes),
			processes: map[agent.Key]*process{},
			watchdog:  l.w.rng.IntN(4) != 0,

			clockOffset: time.Duration(1+l.w.rng.Int64N(1000)) * time.Second,
			clockRate:   []float64{1 / 1.01, 1, 1.01}[l.w.rng.IntN(3)],
		}
		l.workers = append(l.workers, sw)
		sw.start()
	}
	for i := range 3 {
		u := &user{l: l, id: i + 1}
		l.users = append(l.users, u)
		u.think()
	}
	switch {
	case l.racks:
		l.scheduleRackFault()
	case l.workerFaults:
		l.scheduleFault()
	}
}

func (l *clusterWorkload) probe() []byte { return cluster.Command{}.Encode() }

// recoveryLimit leaves time to run everything that was submitted.
func (l *clusterWorkload) recoveryLimit() int64 { return 120 * second }

// stopFaults repairs everything, except that one machine may stay dead for good.
// Its tasks must then move elsewhere without its help.
func (l *clusterWorkload) stopFaults() {
	l.unsure = true
	if l.workerFaults && l.w.rng.IntN(2) == 0 {
		sw := l.workers[l.w.rng.IntN(len(l.workers))]
		sw.gone = true
		sw.crash(true)
	}
	for _, sw := range l.workers {
		clear(sw.cutTo)
		clear(sw.cutFrom)
		sw.hung = false
		if sw.agent == nil && !sw.gone {
			sw.start()
		}
	}
}

func (l *clusterWorkload) now() time.Time { return time.UnixMicro(l.w.now) }

// clusterApp is the scheduler part of one control plane node.
type clusterApp struct {
	l          *clusterWorkload
	n          *simNode
	machine    *cluster.Machine
	controller *controller.Controller
	stepped    uint64 // state version at the latest step
}

func (l *clusterWorkload) newApp(n *simNode) app {
	a := &clusterApp{l: l, n: n, machine: cluster.NewMachine()}
	a.controller = controller.New(a.machine, time.Duration(l.workerTimeout)*time.Microsecond,
		func(c cluster.Command, done func()) {
			if len(c.Renew) > 0 && l.w.quiescing && l.settled() {
				// Leases are renewed forever, but a run ends when all nodes have applied
				// the same log. Without renewals that takes less time than a lease lasts.
				done()
				return
			}
			l.w.propose(n, c.Encode(), func(node.Result) { done() })
		})
	incarnation := n.incarnation
	var tick func()
	tick = func() {
		if n.incarnation == incarnation && n.replica != nil {
			a.step()
			l.w.after(stepEvery, tick)
		}
	}
	l.w.after(stepEvery, tick)
	return a
}

func (a *clusterApp) step() {
	a.machine.Read(func(s *cluster.State) { a.stepped = s.Version() })
	a.controller.Step(a.l.now(), a.n.replica.Status())
}

// flushed steps the controller after the state changed, as the server does.
func (a *clusterApp) flushed() {
	var version uint64
	a.machine.Read(func(s *cluster.State) { version = s.Version() })
	if version != a.stepped {
		a.step()
	}
}

// Apply implements node.StateMachine.
func (a *clusterApp) Apply(e raft.Entry) any {
	got := a.machine.Apply(e)
	a.l.onCommit(e)
	return got
}

// Snapshot implements node.StateMachine.
func (a *clusterApp) Snapshot() []byte { return a.machine.Snapshot() }

// Restore implements node.StateMachine.
func (a *clusterApp) Restore(b []byte) error { return a.machine.Restore(b) }

// onCommit advances truth and checks the scheduler's invariants on it.
func (l *clusterWorkload) onCommit(e raft.Entry) {
	var version uint64
	l.truth.Read(func(s *cluster.State) { version = s.Version() })
	if uint64(e.Index) <= version {
		return
	}
	unreachable := func() (n int) {
		l.truth.Read(func(s *cluster.State) { n = len(s.Unreachable()) })
		return n
	}
	before := unreachable()
	l.truth.Apply(e)
	switch after := unreachable(); {
	case after > before:
		l.w.stats.Unreachable += after - before
	case bytes.Contains(e.Data, []byte(`"Dead"`)):
		l.w.stats.DeadAfterWait += before - after
	}
	l.unsure = true
	l.truth.Read(func(s *cluster.State) {
		if err := l.checkState(s); err != nil {
			l.w.fail(fmt.Errorf("after command %d %s: %w", e.Index, e.Data, err))
		}
	})
}

// checkState recomputes everything from the jobs, so that a mistake in the
// state's own bookkeeping does not hide itself.
func (l *clusterWorkload) checkState(s *cluster.State) error {
	used := map[string]cluster.Resources{}
	for _, job := range s.Jobs() {
		if id, ok := l.submitted[job.Spec.Name]; ok && id != job.ID {
			return fmt.Errorf("one submission of %q created jobs %d and %d", job.Spec.Name, id, job.ID)
		}
		l.submitted[job.Spec.Name] = job.ID
		for i, t := range job.Tasks {
			id := cluster.TaskID{Job: job.ID, Index: i}
			k := agent.Key{Task: id, Epoch: t.Epoch}
			if t.State.Placed() {
				used[t.Worker] = used[t.Worker].Add(job.Spec.Resources)
				w := s.Worker(t.Worker)
				if !w.Alive || w.Incarnation != t.Incarnation {
					return fmt.Errorf("task %v is %s on incarnation %d of %s, which is gone", id, t.State, t.Incarnation, t.Worker)
				}
				at := assignment{t.Worker, t.Incarnation}
				if old, ok := l.assigned[k]; ok && old != at {
					return fmt.Errorf("task %v epoch %d was assigned to both %+v and %+v", id, t.Epoch, old, at)
				}
				l.assigned[k] = at
			}
			if t.State == cluster.Succeeded || t.State == cluster.Failed {
				p := l.processes[k]
				if p == nil || p.exit == nil || p.exit.OK() != (t.State == cluster.Succeeded) {
					return fmt.Errorf("task %v epoch %d is recorded as %s, but its process says otherwise", id, t.Epoch, t.State)
				}
			}
		}
	}
	for _, w := range s.Workers() {
		// A node tells a worker only about changes that the state admits to.
		now := workerView{s.AssignmentsChanged(w.Name), s.Assignments(w.Name, w.Incarnation)}
		now.assignments.Version = 0
		if old := l.work[w.Name]; old.changed == now.changed && !reflect.DeepEqual(old, now) {
			return fmt.Errorf("the assignments of %s changed unnoticed from %+v to %+v", w.Name, old.assignments, now.assignments)
		}
		l.work[w.Name] = now
		if w.Alive && !used[w.Name].Fits(w.Capacity) {
			return fmt.Errorf("overcommit: tasks on %s need %+v of %+v", w.Name, used[w.Name], w.Capacity)
		}
	}
	return l.checkMortal(s)
}

// settled reports whether every request was answered and every task has either
// ended, is a service that runs, or cannot fit even though no job that will end
// holds any resources.
func (l *clusterWorkload) settled() bool {
	if l.unsure {
		l.isSettled, l.unsure = l.checkSettled(), false
	}
	return l.isSettled
}

func (l *clusterWorkload) checkSettled() bool {
	for _, u := range l.users {
		if u.pending != nil {
			return false
		}
	}
	ok := true
	l.truth.Read(func(s *cluster.State) {
		for _, sw := range l.workers {
			w := s.Worker(sw.name)
			if sw.gone {
				ok = ok && (w == nil || !w.Alive)
				continue
			}
			if w == nil || !w.Alive || sw.agent.Incarnation() != w.Incarnation {
				ok = false
				return
			}
		}
		for _, job := range s.Jobs() {
			service := job.Spec.Command[0] == cmdServe && !job.StopRequested
			for i, t := range job.Tasks {
				switch {
				case t.State.Final():
				case t.State == cluster.Running && service:
					// It may just have been killed, which will be reported.
					p := l.processes[agent.Key{Task: cluster.TaskID{Job: job.ID, Index: i}, Epoch: t.Epoch}]
					ok = ok && (p.deadline == 0 || p.exit == nil)
				case t.State == cluster.Pending && !fitsAnywhere(s, job.Spec):
				default:
					ok = false
				}
			}
		}
	})
	return ok
}

func fitsAnywhere(s *cluster.State, spec cluster.JobSpec) bool {
	for _, w := range s.Workers() {
		if w.Alive && w.Accepts(spec, w.Free()) {
			return true
		}
	}
	return false
}

func (l *clusterWorkload) verify() error {
	var want []byte
	for i, n := range l.w.nodes {
		var got []byte
		n.app.(*clusterApp).machine.Read(func(s *cluster.State) { got = s.Encode() })
		if i == 0 {
			want = got
		} else if !bytes.Equal(got, want) {
			return fmt.Errorf("nodes 1 and %d applied the same log but hold different states:\n%s\n%s", n.id, want, got)
		}
	}

	var err error
	l.truth.Read(func(s *cluster.State) {
		// The processes that exist are exactly those that should.
		running := map[agent.Key]bool{}
		for _, job := range s.Jobs() {
			for i, t := range job.Tasks {
				switch {
				case t.State == cluster.Running:
					running[agent.Key{Task: cluster.TaskID{Job: job.ID, Index: i}, Epoch: t.Epoch}] = true
				case t.State == cluster.Pending:
					l.w.stats.TasksUnplaced++
				}
			}
			l.w.stats.Jobs++
		}
		for _, sw := range l.workers {
			for _, k := range sorted(sw.processes) {
				if !running[k] {
					err = fmt.Errorf("%s still runs %v epoch %d, which the control plane does not know of", sw.name, k.Task, k.Epoch)
				}
				delete(running, k)
			}
		}
		if len(running) > 0 {
			err = fmt.Errorf("tasks %v are recorded as running but have no process", sorted(running))
		}
		// Nothing that a user was told may have been lost.
		for _, id := range l.answered {
			if s.Job(id) == nil {
				err = fmt.Errorf("job %d was acknowledged but does not exist", id)
			}
		}
	})
	return err
}

// asJSON formats a message for traces. Unlike %+v it follows pointers.
func asJSON(v any) string {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return string(b)
}

// Users.

// user submits and stops jobs. Unlike a kv client it repeats a request until it is
// answered, on any node, relying on its session for deduplication.
type user struct {
	l       *clusterWorkload
	id      int
	session uint64
	seq     uint64
	jobs    []cluster.JobID // submitted by this user and acknowledged
	pending *request
}

type request struct {
	command  cluster.Command
	attempts int
	// newest is the newest job that existed when the request was first sent.
	newest cluster.JobID
}

func (u *user) think() {
	u.l.w.after(u.l.w.between(0, 500*ms), func() {
		if u.l.w.quiescing {
			return
		}
		u.pending = &request{command: u.next()}
		u.l.truth.Read(func(s *cluster.State) {
			for _, j := range s.Jobs() {
				u.pending.newest = j.ID
			}
		})
		u.try(u.pending)
	})
}

func (u *user) next() cluster.Command {
	if u.session == 0 {
		return cluster.Command{OpenSession: true}
	}
	u.seq++
	c := cluster.Command{Session: u.session, Seq: u.seq}
	if len(u.jobs) > 0 && u.l.w.rng.IntN(4) == 0 {
		c.Stop = u.jobs[u.l.w.rng.IntN(len(u.jobs))]
	} else {
		spec := u.l.randomSpec(fmt.Sprintf("u%d.%d", u.id, u.seq))
		c.Submit = &spec
	}
	return c
}

// try sends the request to a node and arranges the next attempt.
func (u *user) try(r *request) {
	if u.pending != r {
		return
	}
	w := u.l.w
	r.attempts++
	if r.attempts > 1 {
		w.stats.OpsRetried++
		// Sometimes give up. The request may still take effect, but no more than
		// once, and not after a later request of this session.
		if r.command.Submit != nil && !w.quiescing && w.rng.IntN(20) == 0 {
			w.stats.OpsUnknown++
			u.pending = nil
			u.think()
			return
		}
	}
	n := w.leaderHint()
	describe := func() string { return fmt.Sprintf("user %d -> node %d: %s", u.id, n.id, r.command.Encode()) }
	w.transmit(false, describe, func() bool {
		w.propose(n, r.command.Encode(), func(res node.Result) {
			w.transmit(false, func() string { return fmt.Sprintf("node %d -> user %d: %+v", n.id, u.id, res) }, func() bool {
				u.finish(r, res)
				return true
			})
		})
		return n.replica != nil
	})
	w.after(userTimeout, func() { u.try(r) })
}

func (u *user) finish(r *request, res node.Result) {
	if u.pending != r {
		return
	}
	w := u.l.w
	if res.Err != nil {
		if !errors.Is(res.Err, raft.ErrNotLeader) && !errors.Is(res.Err, node.ErrSuperseded) && !errors.Is(res.Err, node.ErrUnknownOutcome) {
			w.fail(fmt.Errorf("user %d: unexpected error: %w", u.id, res.Err))
		}
		w.stats.OpsRejected++
		return // the next attempt is already scheduled
	}
	u.l.unsure = true
	out := res.Value.(cluster.Result)
	if out.Err != "" {
		w.fail(fmt.Errorf("user %d: %s failed: %w", u.id, r.command.Encode(), out.Err))
		return
	}
	u.pending = nil
	w.stats.OpsCompleted++
	switch id := cluster.JobID(out.ID); {
	case r.command.OpenSession:
		u.session, u.seq = out.ID, 0
	case r.command.Submit != nil:
		if u.l.submitted[r.command.Submit.Name] != id || id <= r.newest {
			w.fail(fmt.Errorf("submission of %q was answered with job %d, but created %d after %d",
				r.command.Submit.Name, id, u.l.submitted[r.command.Submit.Name], r.newest))
		}
		u.jobs = append(u.jobs, id)
		u.l.answered = append(u.l.answered, id)
	case r.command.Stop != 0:
		u.l.truth.Read(func(s *cluster.State) {
			if j := s.Job(id); !j.StopRequested && !j.Finished() {
				w.fail(fmt.Errorf("job %d goes on although its stop was acknowledged", id))
			}
		})
	}
	u.think()
}

// leaderHint returns a random node, or more often one that a random node believes
// to be the leader.
func (w *World) leaderHint() *simNode {
	n := w.nodes[w.rng.IntN(len(w.nodes))]
	if n.replica != nil && w.rng.IntN(5) != 0 {
		if leader := n.replica.Status().Leader; leader != raft.None {
			return w.nodes[leader-1]
		}
	}
	return n
}

// The commands that simulated processes understand.
const (
	cmdWork  = "work"  // ends well after a while
	cmdSlow  = "slow"  // ends well after some seconds
	cmdFlaky = "flaky" // ends after a while, often with an error
	cmdServe = "serve" // runs until it is stopped
)

func (l *clusterWorkload) randomSpec(name string) cluster.JobSpec {
	rng := l.w.rng
	command := []string{cmdWork, cmdWork, cmdWork, cmdFlaky, cmdServe}[rng.IntN(5)]
	var disconnect time.Duration
	if l.w.chance(l.mortal) {
		disconnect = time.Second + time.Duration(rng.Int64N(1000))*time.Millisecond
		if rng.IntN(2) == 0 {
			command = cmdSlow // most others end before their deadline
		}
	}
	return cluster.JobSpec{
		Name:     name,
		Command:  []string{command},
		Replicas: 1 + rng.IntN(4),
		Resources: cluster.Resources{
			CPUMilli:    250 * (1 + rng.Int64N(6)),
			MemoryBytes: 50 * (1 + rng.Int64N(6)),
		},
		Strategy:   []cluster.Strategy{cluster.BestFit, cluster.Spread}[rng.IntN(2)],
		MaxRetries: rng.IntN(3),

		DisconnectTimeout: disconnect,
	}
}
