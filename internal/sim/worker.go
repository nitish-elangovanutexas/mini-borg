package sim

import (
	"cmp"
	"fmt"
	"maps"
	"slices"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// simWorker is a worker machine. It runs the production agent against simulated
// processes.
type simWorker struct {
	l        *clusterWorkload
	name     string
	capacity cluster.Resources
	// cutTo and cutFrom are the broken links to and from each node.
	cutTo, cutFrom []bool

	agent *agent.Agent // nil while down
	boot  int
	gone  bool // the machine will never return
	// target is the node the agent talks to. It moves on after silence.
	target  *simNode
	silence int
	// processes are those that exist on the machine. They outlive the agent if
	// only the agent dies.
	processes map[agent.Key]*process
}

type process struct {
	worker      *simWorker
	incarnation uint64
	key         agent.Key
	need        cluster.Resources
	exit        *cluster.Exit // nil while running
}

func (sw *simWorker) start() {
	// The production agent kills what an earlier one left behind before it does
	// anything else. A machine that lost power has nothing left.
	for _, k := range sorted(sw.processes) {
		sw.end(sw.processes[k], cluster.Exit{Code: -1, Reason: "killed at agent start"})
	}
	sw.boot++
	sw.agent = agent.New(sw.name, sw)
	sw.target = sw.l.w.leaderHint()
	sw.l.w.tracef("%s starts", sw.name)
	sw.heartbeatLoop(sw.boot)
}

func (sw *simWorker) heartbeatLoop(boot int) {
	sw.l.w.after(sw.l.w.between(heartbeatEvery/2, heartbeatEvery), func() {
		if sw.agent != nil && sw.boot == boot {
			sw.contact()
			sw.heartbeatLoop(boot)
		}
	})
}

// contact sends a registration or a heartbeat.
func (sw *simWorker) contact() {
	w := sw.l.w
	if sw.silence++; sw.silence > 2 {
		sw.target, sw.silence = w.leaderHint(), 0
	}
	n, boot := sw.target, sw.boot
	at := n.id - 1
	alive := func() bool { return sw.agent != nil && sw.boot == boot }

	if sw.agent.NeedsRegistration() {
		c := cluster.Command{Register: &cluster.Registration{Worker: sw.name, Capacity: sw.capacity}}
		w.transmit(sw.cutTo[at], func() string { return fmt.Sprintf("%s -> node %d: register", sw.name, n.id) }, func() bool {
			w.propose(n, c.Encode(), func(res node.Result) {
				if res.Err != nil {
					return
				}
				id := res.Value.(cluster.Result).ID
				w.transmit(sw.cutFrom[at], func() string { return fmt.Sprintf("node %d -> %s: incarnation %d", n.id, sw.name, id) }, func() bool {
					if alive() {
						sw.silence = 0
						sw.agent.Registered(id)
						sw.l.unsure = true
					}
					return alive()
				})
			})
			return n.replica != nil
		})
		return
	}

	r, ok := sw.agent.Report()
	if !ok {
		return // still stopping what an earlier incarnation left
	}
	w.transmit(sw.cutTo[at], func() string { return fmt.Sprintf("%s -> node %d: %s", sw.name, n.id, asJSON(r)) }, func() bool {
		if n.replica == nil {
			return false
		}
		a := n.app.(*clusterApp)
		a.controller.Heartbeat(sw.l.now(), r)
		// The server answers only while it leads. Here every node answers from
		// whatever state it has, because workers must be safe even so.
		var as cluster.Assignments
		a.machine.Read(func(s *cluster.State) { as = s.Assignments(r.Worker, r.Incarnation) })
		leads := n.replica.Status().Role == raft.Leader
		w.transmit(sw.cutFrom[at], func() string { return fmt.Sprintf("node %d -> %s: %s", n.id, sw.name, traceAssignments(as)) }, func() bool {
			if alive() {
				if leads {
					sw.silence = 0
				}
				sw.agent.Handle(as)
				sw.l.unsure = sw.l.unsure || as.Fenced
			}
			return alive()
		})
		return true
	})
}

func traceAssignments(as cluster.Assignments) string {
	s := fmt.Sprintf("incarnation=%d version=%d fenced=%v", as.Incarnation, as.Version, as.Fenced)
	for _, t := range as.Tasks {
		s += fmt.Sprintf(" %v/%d stop=%v", t.Task, t.Epoch, t.Stop)
	}
	return s
}

// Start implements agent.Runtime. It checks what the scheduler promises about the
// real world, which may differ from what the control plane believes.
func (sw *simWorker) Start(k agent.Key, spec cluster.JobSpec) {
	l := sw.l
	p := &process{worker: sw, incarnation: sw.agent.Incarnation(), key: k, need: spec.Resources}
	l.w.tracef("%s runs %v epoch %d", sw.name, k.Task, k.Epoch)
	if at, ok := l.assigned[k]; !ok || at != (assignment{sw.name, p.incarnation}) {
		l.w.fail(fmt.Errorf("%s starts %v epoch %d without a committed assignment", sw.name, k.Task, k.Epoch))
	}
	if l.processes[k] != nil {
		l.w.fail(fmt.Errorf("%v epoch %d is started twice", k.Task, k.Epoch))
	}
	used := p.need
	for _, other := range sw.processes {
		used = used.Add(other.need)
	}
	if !used.Fits(sw.capacity) {
		l.w.fail(fmt.Errorf("overcommit: processes on %s need %+v of %+v", sw.name, used, sw.capacity))
	}
	// Two processes of one task are legitimate only if the control plane has given
	// up at least one of their workers. That may also be this one: a lost worker
	// that hears from a node with an old state can still start a stale task.
	l.truth.Read(func(s *cluster.State) {
		goodStanding := func(p *process) bool {
			w := s.Worker(p.worker.name)
			return w.Alive && w.Incarnation == p.incarnation
		}
		for _, other := range l.workers {
			for _, o := range other.processes {
				if o.key.Task == k.Task && goodStanding(o) && goodStanding(p) {
					l.w.fail(fmt.Errorf("%v runs as epoch %d on %s and as epoch %d on %s, both in good standing",
						k.Task, k.Epoch, sw.name, o.key.Epoch, other.name))
				}
			}
		}
	})
	l.processes[k] = p
	sw.processes[k] = p
	l.w.stats.ProcessesStarted++

	exit := cluster.Exit{}
	switch spec.Command[0] {
	case cmdServe:
		return
	case cmdFlaky:
		exit.Code = l.w.rng.IntN(2)
	}
	l.w.after(l.w.between(10*ms, 1500*ms), func() { sw.end(p, exit) })
}

// Stop implements agent.Runtime.
func (sw *simWorker) Stop(k agent.Key) {
	p := sw.processes[k]
	if p == nil {
		sw.l.w.fail(fmt.Errorf("%s stops %v epoch %d, which does not run", sw.name, k.Task, k.Epoch))
		return
	}
	sw.l.w.after(sw.l.w.between(0, 300*ms), func() { sw.end(p, cluster.Exit{Code: -1, Reason: "stopped"}) })
}

// end finishes a process and tells the agent, if it is still the one that
// started it.
func (sw *simWorker) end(p *process, exit cluster.Exit) {
	if p.exit != nil {
		return
	}
	p.exit = &exit
	delete(sw.processes, p.key)
	sw.l.w.tracef("%s: %v epoch %d ends: %+v", sw.name, p.key.Task, p.key.Epoch, exit)
	if sw.agent != nil {
		sw.agent.Exited(p.key, exit)
		sw.contact()
	}
}

// crash stops the agent, and with machine set everything else as well.
func (sw *simWorker) crash(machine bool) {
	w := sw.l.w
	w.stats.WorkerCrashes++
	w.tracef("%s crashes (whole machine: %v)", sw.name, machine)
	sw.agent = nil
	if machine {
		for _, k := range sorted(sw.processes) {
			sw.end(sw.processes[k], cluster.Exit{Code: -1, Reason: "power loss"})
		}
	}
	boot := sw.boot
	w.after(w.between(0, 3*workerTimeout), func() {
		if sw.agent == nil && sw.boot == boot && !sw.gone {
			sw.start()
		}
	})
}

func (l *clusterWorkload) scheduleFault() {
	w := l.w
	w.after(w.between(0, 800*ms), func() {
		if w.quiescing {
			return
		}
		sw := l.workers[w.rng.IntN(len(l.workers))]
		switch w.rng.IntN(5) {
		case 0:
			if sw.agent != nil {
				sw.crash(w.rng.IntN(2) == 0)
			}
		case 1, 2: // cut the worker off, often for longer than its timeout
			w.stats.WorkerPartitions++
			both := w.rng.IntN(2) == 0
			for i := range sw.cutTo {
				sw.cutTo[i] = both || w.rng.IntN(2) == 0
				sw.cutFrom[i] = both || w.rng.IntN(2) == 0
			}
			w.tracef("%s loses links to %v, from %v", sw.name, sw.cutTo, sw.cutFrom)
		default:
			clear(sw.cutTo)
			clear(sw.cutFrom)
		}
		l.scheduleFault()
	})
}

// sorted returns the keys of a map in a fixed order.
func sorted[V any](m map[agent.Key]V) []agent.Key {
	return slices.SortedFunc(maps.Keys(m), func(a, b agent.Key) int {
		return cmp.Or(a.Task.Compare(b.Task), cmp.Compare(a.Epoch, b.Epoch))
	})
}
