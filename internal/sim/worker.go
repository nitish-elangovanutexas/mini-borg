package sim

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"time"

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
	// hung suspends the agent. The rest of the machine goes on.
	hung     bool
	watchdog bool
	// The machine's own clock is wrong by an offset, and runs too fast or too slow by
	// as much as cluster.JobSpec.DeadAfter allows for.
	clockOffset time.Duration
	clockRate   float64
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
	deadline    time.Duration // on the worker's clock, or 0
}

// clock returns the time on the machine's own clock.
func (sw *simWorker) clock() time.Duration {
	return sw.clockOffset + time.Duration(float64(sw.l.w.now)*sw.clockRate)*time.Microsecond
}

// killDelay is how long a kill takes. It is usually short, but the control plane has to
// be right about the longest one, too.
func (sw *simWorker) killDelay() int64 {
	if sw.l.w.rng.IntN(2) == 0 {
		return sw.l.w.between(0, 20*ms)
	}
	return sw.l.w.between(0, cluster.KillMargin.Microseconds()-1*ms)
}

// watch is the watchdog of a process. It does not depend on the agent.
func (sw *simWorker) watch(p *process) {
	left := float64(p.deadline-sw.clock()) / float64(time.Microsecond) / sw.clockRate
	sw.l.w.after(max(int64(left), 0)+1, func() {
		switch {
		case p.exit != nil:
		case sw.clock() < p.deadline:
			sw.watch(p) // it was extended
		default:
			sw.l.w.stats.DisconnectKills++
			sw.l.w.after(sw.killDelay(), func() {
				sw.end(p, cluster.Exit{Code: -1, Reason: "killed at its deadline", Disconnected: true})
			})
		}
	})
}

func (sw *simWorker) start() {
	// The production agent kills what an earlier one left behind before it does
	// anything else. A machine that lost power has nothing left.
	for _, k := range sorted(sw.processes) {
		sw.end(sw.processes[k], cluster.Exit{Code: -1, Reason: "killed at agent start"})
	}
	sw.boot++
	sw.hung = false
	sw.agent = agent.New(sw.name, sw)
	sw.target = sw.l.w.leaderHint()
	sw.l.w.tracef("%s starts", sw.name)
	sw.heartbeatLoop(sw.boot)
}

func (sw *simWorker) heartbeatLoop(boot int) {
	sw.l.w.after(sw.l.w.between(heartbeatEvery/2, heartbeatEvery), func() {
		if sw.agent != nil && sw.boot == boot {
			if !sw.hung {
				sw.contact()
			}
			sw.heartbeatLoop(boot)
		}
	})
}

// contact sends a registration or a heartbeat.
func (sw *simWorker) contact() {
	w := sw.l.w
	if sw.silence++; sw.silence > 2 {
		// Like a real client, move on at once from nodes that cannot be reached.
		sw.target, sw.silence = w.leaderHint(), 0
		for range 5 {
			if sw.cutTo[sw.target.id-1] {
				sw.target = w.leaderHint()
			}
		}
	}
	n, boot := sw.target, sw.boot
	at := n.id - 1
	alive := func() bool { return sw.agent != nil && sw.boot == boot && !sw.hung }

	if sw.agent.NeedsRegistration() {
		c := cluster.Command{Register: &cluster.Registration{
			Worker: sw.name, Capacity: sw.capacity, Watchdog: sw.watchdog, Previous: sw.agent.Previous(),
		}}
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

	r, ok := sw.agent.Report(sw.clock())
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
				waited := sw.agent.Waiting()
				sw.agent.Handle(sw.clock(), as)
				if sw.agent.Waiting() && !waited {
					sw.contact()
				}
				sw.l.unsure = sw.l.unsure || as.Fenced
			}
			return alive()
		})
		return true
	})
}

func traceAssignments(as cluster.Assignments) string {
	s := fmt.Sprintf("incarnation=%d version=%d fenced=%v renewed=%v", as.Incarnation, as.Version, as.Fenced, as.Renewed)
	for _, t := range as.Tasks {
		s += fmt.Sprintf(" %v/%d stop=%v", t.Task, t.Epoch, t.Stop)
	}
	return s
}

// Start implements agent.Runtime. It checks what the scheduler promises about the
// real world, which may differ from what the control plane believes.
func (sw *simWorker) Start(k agent.Key, spec cluster.JobSpec, deadline time.Duration) {
	l := sw.l
	p := &process{worker: sw, incarnation: sw.agent.Incarnation(), key: k, need: spec.Resources, deadline: deadline}
	l.w.tracef("%s runs %v epoch %d, deadline %v at %v", sw.name, k.Task, k.Epoch, deadline, sw.clock())
	if spec.KilledOnDisconnect() != (deadline != 0) || deadline != 0 && !sw.watchdog {
		l.w.fail(fmt.Errorf("%s starts %v with deadline %v and disconnect timeout %v", sw.name, k.Task, deadline, spec.DisconnectTimeout))
	}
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
	if deadline != 0 {
		l.w.stats.MortalStarted++
		l.truth.Read(func(s *cluster.State) {
			if err := l.checkMortal(s); err != nil {
				l.w.fail(err)
			}
		})
		sw.watch(p)
	}

	exit, limit := cluster.Exit{}, 1500*ms
	switch spec.Command[0] {
	case cmdServe:
		return
	case cmdFlaky:
		exit.Code = l.w.rng.IntN(2)
	case cmdSlow:
		if !l.w.quiescing { // it only matters during faults, and recovery has a time limit
			limit = 6 * second
		}
	}
	l.w.after(l.w.between(10*ms, limit), func() { sw.end(p, exit) })
}

// Extend implements agent.Runtime.
func (sw *simWorker) Extend(k agent.Key, deadline time.Duration) {
	p := sw.processes[k]
	if p == nil {
		return // it was just killed
	}
	if p.deadline == 0 || deadline <= p.deadline {
		sw.l.w.fail(fmt.Errorf("%s changes the deadline of %v from %v to %v", sw.name, k.Task, p.deadline, deadline))
	}
	if sw.clock() < p.deadline { // otherwise the kill is on its way
		p.deadline = deadline
	}
}

// checkMortal is what jobs with a DisconnectTimeout are promised: a process exists
// only while the control plane counts on it. Once a task is waiting for a new place,
// has one, or is finished, no old process is left anywhere.
func (l *clusterWorkload) checkMortal(s *cluster.State) error {
	for _, sw := range l.workers {
		for _, p := range sw.processes {
			if p.deadline == 0 {
				continue
			}
			t := s.Job(p.key.Task.Job).Tasks[p.key.Task.Index]
			if t.Epoch != p.key.Epoch || !t.State.Placed() && t.State != cluster.Unreachable {
				return fmt.Errorf("%v epoch %d still runs on %s, but the task is %s in epoch %d", p.key.Task, p.key.Epoch, sw.name, t.State, t.Epoch)
			}
		}
	}
	return nil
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
	sw.l.unsure = true
	sw.l.w.tracef("%s: %v epoch %d ends: %+v", sw.name, p.key.Task, p.key.Epoch, exit)
	if sw.agent != nil {
		sw.agent.Exited(p.key, exit)
		if !sw.hung {
			sw.contact()
		}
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
	for _, k := range sorted(sw.processes) { // watchdogs notice that the agent is gone
		if p := sw.processes[k]; p.deadline != 0 {
			w.after(sw.killDelay(), func() { sw.end(p, cluster.Exit{Code: -1, Reason: "agent died", Disconnected: true}) })
		}
	}
	boot := sw.boot
	w.after(w.between(0, 3*second), func() {
		if sw.agent == nil && sw.boot == boot && !sw.gone {
			sw.start()
		}
	})
}

// hang suspends the agent for a while. Its processes and their watchdogs go on.
func (sw *simWorker) hang(limit int64) {
	w, boot := sw.l.w, sw.boot
	w.stats.WorkerHangs++
	w.tracef("%s hangs", sw.name)
	sw.hung = true
	w.after(w.between(0, limit), func() {
		if sw.boot == boot {
			w.tracef("%s goes on", sw.name)
			sw.hung = false
		}
	})
}

// scheduleRackFault cuts a rack off and connects it again. While it is cut off, its
// workers know only its node, which soon has an outdated state but does not know that.
func (l *clusterWorkload) scheduleRackFault() {
	w := l.w
	w.after(w.between(second, 3*second), func() {
		if w.quiescing {
			return
		}
		w.stats.RackPartitions++
		n := int(w.victim().id - 1)
		inside := make([]bool, len(l.workers))
		for i, sw := range l.workers {
			inside[i] = w.rng.IntN(2) == 0
			for to := range sw.cutTo {
				cut := inside[i] != (to == n)
				sw.cutTo[to], sw.cutFrom[to] = cut, cut
			}
			if inside[i] {
				sw.target = w.nodes[n]
				if w.rng.IntN(3) == 0 {
					// It wakes up to an answer that was right some seconds ago.
					sw.hang(5 * second)
				}
			}
		}
		for i := range w.cut {
			w.cut[i][n], w.cut[n][i] = i != n, i != n
		}
		w.tracef("node %d is cut off with workers %v", n+1, inside)
		w.after(w.between(second, 10*second), func() {
			if w.quiescing {
				return
			}
			for i := range w.cut {
				clear(w.cut[i])
			}
			for _, sw := range l.workers {
				clear(sw.cutTo)
				clear(sw.cutFrom)
			}
			w.tracef("the rack is connected again")
			l.scheduleRackFault()
		})
	})
}

func (l *clusterWorkload) scheduleFault() {
	w := l.w
	w.after(w.between(0, 800*ms), func() {
		if w.quiescing {
			return
		}
		sw := l.workers[w.rng.IntN(len(l.workers))]
		switch w.rng.IntN(6) {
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
		case 3:
			sw.hang(5 * second)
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
