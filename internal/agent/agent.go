// Package agent runs on every worker machine. It keeps the local processes equal
// to what the control plane has assigned.
//
// Agent is the protocol without goroutines, clock or I/O, so the simulator runs it
// unchanged. Run connects it to a control plane and to real time.
//
// Three rules keep a worker safe that has lost contact, whatever messages are
// lost, delayed or repeated and whichever node it talks to:
//
//  1. It obeys only assignments for its own incarnation.
//  2. It ignores assignments older than the newest it has seen. Versions are log
//     indexes, so this holds across leaders.
//  3. It registers only while nothing runs. The control plane may therefore treat
//     everything placed on an earlier incarnation as gone.
//
// Tasks with a DisconnectTimeout need a fourth one, because the control plane relies
// on their death without hearing of it:
//
//  4. Such a task runs only until the timeout has passed since the agent sent the
//     latest report whose arrival is committed. The time at which the confirmation
//     arrives does not matter, since it can be delayed.
//
// The agent decides on that deadline, and the Runtime enforces it even if the agent
// hangs or dies. Times are readings of the worker's own clock. That clock must never
// go back, must keep counting while the machine sleeps, and is above zero.
package agent

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

// Key identifies one execution of a task.
type Key struct {
	Task  cluster.TaskID
	Epoch uint64
}

func (k Key) compare(o Key) int {
	return cmp.Or(k.Task.Compare(o.Task), cmp.Compare(k.Epoch, o.Epoch))
}

// Runtime runs processes. Neither method may block for long.
type Runtime interface {
	// Start begins an execution. Its end, or the failure to start it, must be
	// reported through Agent.Exited, but not before Start returns. If deadline is
	// not 0, the execution must be killed at that time, whatever happens to the agent,
	// and its exit marked as Disconnected.
	Start(k Key, spec cluster.JobSpec, deadline time.Duration)
	// Extend replaces the deadline of an execution by a later one.
	Extend(k Key, deadline time.Duration)
	// Stop ends an execution. The exit is reported in the same way.
	Stop(k Key)
}

type execution struct {
	stopping bool
	exit     *cluster.Exit // nil while the process may be running
	timeout  time.Duration // JobSpec.DisconnectTimeout
}

// Agent is the protocol state of a worker. It is not safe for concurrent use.
type Agent struct {
	name    string
	runtime Runtime
	// incarnation is 0 while the agent is not registered.
	incarnation uint64
	previous    uint64 // the incarnation before this one
	version     uint64
	// renewed is when the latest report was sent of which the agent knows that it
	// arrived, or 0.
	renewed time.Duration
	// waiting says that an assigned task cannot start before a report is confirmed.
	waiting bool
	// tasks holds finished executions too, until the control plane has recorded
	// them. Otherwise an answer that crossed with the exit would start them again.
	tasks map[Key]*execution
}

// New creates an agent. Nothing from an earlier life of this worker may still be
// running.
func New(name string, runtime Runtime) *Agent {
	return &Agent{name: name, runtime: runtime, tasks: map[Key]*execution{}}
}

// Incarnation returns the current registration, or 0.
func (a *Agent) Incarnation() uint64 { return a.incarnation }

// Previous returns the incarnation that was given up last, or 0. Nothing that it ran
// is left once the agent needs registration.
func (a *Agent) Previous() uint64 { return a.previous }

// Waiting reports whether a task waits for the confirmation of a report.
func (a *Agent) Waiting() bool { return a.waiting }

// NeedsRegistration reports whether the agent should register now.
func (a *Agent) NeedsRegistration() bool { return a.incarnation == 0 && len(a.tasks) == 0 }

// Registered handles the answer to a registration.
func (a *Agent) Registered(incarnation uint64) {
	if !a.NeedsRegistration() {
		return // a late answer to a repeated request
	}
	a.incarnation = incarnation
	// States older than the registration do not contain it and would fence us.
	a.version = max(a.version, incarnation)
}

// Handle reconciles the local processes with the control plane's view.
func (a *Agent) Handle(now time.Duration, as cluster.Assignments) {
	if a.incarnation == 0 || as.Worker != a.name || as.Incarnation != a.incarnation || as.Version < a.version {
		return
	}
	a.version = as.Version
	if as.Fenced {
		a.fence()
		return
	}
	if as.Renewed > a.renewed {
		a.renewed = as.Renewed
		for _, k := range a.keys() {
			if e := a.tasks[k]; e.exit == nil && e.timeout != 0 {
				a.runtime.Extend(k, a.renewed+e.timeout)
			}
		}
	}
	a.waiting = false
	wanted := map[Key]bool{}
	for _, t := range as.Tasks {
		k := Key{t.Task, t.Epoch}
		wanted[k] = true
		e := a.tasks[k]
		switch {
		case e == nil && t.Stop:
			a.tasks[k] = &execution{exit: &cluster.Exit{Code: -1, Reason: "stopped before it started"}}
		case e == nil:
			deadline := time.Duration(0)
			if t.Spec.KilledOnDisconnect() {
				deadline = a.renewed + t.Spec.DisconnectTimeout
				if a.renewed == 0 || now >= deadline {
					// Without a valid lease the task may already run elsewhere.
					a.waiting = true
					continue
				}
			}
			a.tasks[k] = &execution{timeout: t.Spec.DisconnectTimeout}
			a.runtime.Start(k, t.Spec, deadline)
		case t.Stop:
			a.stop(k, e)
		}
	}
	for _, k := range a.keys() {
		if wanted[k] {
			continue
		}
		if e := a.tasks[k]; e.exit != nil {
			delete(a.tasks, k) // recorded by the control plane
		} else {
			a.stop(k, e)
		}
	}
}

// fence gives up the incarnation: others have been told to run its tasks.
func (a *Agent) fence() {
	a.previous, a.incarnation = a.incarnation, 0
	a.renewed, a.waiting = 0, false
	for _, k := range a.keys() {
		if e := a.tasks[k]; e.exit != nil {
			delete(a.tasks, k)
		} else {
			a.stop(k, e)
		}
	}
}

func (a *Agent) stop(k Key, e *execution) {
	if e.exit == nil && !e.stopping {
		e.stopping = true
		a.runtime.Stop(k)
	}
}

// Exited records the end of an execution.
func (a *Agent) Exited(k Key, exit cluster.Exit) {
	e := a.tasks[k]
	switch {
	case e == nil:
	case a.incarnation == 0:
		delete(a.tasks, k) // nobody is waiting for this result any more
	default:
		e.exit = &exit
	}
}

// Report returns the heartbeat to send, or false while the agent is unregistered. It
// must not be sent before now.
func (a *Agent) Report(now time.Duration) (cluster.WorkerReport, bool) {
	r := cluster.WorkerReport{Worker: a.name, Incarnation: a.incarnation, SentAt: now}
	for _, k := range a.keys() {
		r.Tasks = append(r.Tasks, cluster.TaskReport{Task: k.Task, Epoch: k.Epoch, Exit: a.tasks[k].exit})
	}
	return r, a.incarnation != 0
}

func (a *Agent) keys() []Key { return slices.SortedFunc(maps.Keys(a.tasks), Key.compare) }
