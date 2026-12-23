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
package agent

import (
	"cmp"
	"maps"
	"slices"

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
	// reported through Agent.Exited, but not before Start returns.
	Start(k Key, spec cluster.JobSpec)
	// Stop ends an execution. The exit is reported in the same way.
	Stop(k Key)
}

type execution struct {
	stopping bool
	exit     *cluster.Exit // nil while the process may be running
}

// Agent is the protocol state of a worker. It is not safe for concurrent use.
type Agent struct {
	name    string
	runtime Runtime
	// incarnation is 0 while the agent is not registered.
	incarnation uint64
	version     uint64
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
func (a *Agent) Handle(as cluster.Assignments) {
	if a.incarnation == 0 || as.Worker != a.name || as.Incarnation != a.incarnation || as.Version < a.version {
		return
	}
	a.version = as.Version
	if as.Fenced {
		a.fence()
		return
	}
	wanted := map[Key]bool{}
	for _, t := range as.Tasks {
		k := Key{t.Task, t.Epoch}
		wanted[k] = true
		e := a.tasks[k]
		switch {
		case e == nil && t.Stop:
			a.tasks[k] = &execution{exit: &cluster.Exit{Code: -1, Reason: "stopped before it started"}}
		case e == nil:
			a.tasks[k] = &execution{}
			a.runtime.Start(k, t.Spec)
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
	a.incarnation = 0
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

// Report returns the heartbeat to send, or false while the agent is unregistered.
func (a *Agent) Report() (cluster.WorkerReport, bool) {
	r := cluster.WorkerReport{Worker: a.name, Incarnation: a.incarnation}
	for _, k := range a.keys() {
		r.Tasks = append(r.Tasks, cluster.TaskReport{Task: k.Task, Epoch: k.Epoch, Exit: a.tasks[k].exit})
	}
	return r, a.incarnation != 0
}

func (a *Agent) keys() []Key { return slices.SortedFunc(maps.Keys(a.tasks), Key.compare) }
