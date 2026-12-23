// Package controller performs the duties of the leading control plane node: it
// places waiting tasks, records what workers report and declares silent workers
// lost.
//
// A Controller only proposes commands. It may be wrong about being the leader or
// about the current state without causing harm, because every command is checked
// when it is applied. It has no goroutines and reads no clock, so the simulator
// runs it unchanged. Its methods are not safe for concurrent use.
package controller

import (
	"cmp"
	"slices"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/scheduler"
)

const (
	// DefaultWorkerTimeout is how long a worker may be silent before its tasks
	// are given to others.
	DefaultWorkerTimeout = 3 * time.Second
	// StepInterval is how often Step should run when nothing else calls for it.
	StepInterval = 100 * time.Millisecond

	// These keep commands below node.MaxCommandSize even with the longest worker
	// names and exit reasons.
	maxPlacements  = 128
	maxTaskReports = 16
	maxRenewals    = 128
	maxDead        = 128
)

// Propose replicates a command. It must call done once the outcome is known, but
// may never do so if the node loses its leadership.
type Propose func(c cluster.Command, done func())

// Controller belongs to one node and is active only while that node leads.
type Controller struct {
	machine       *cluster.Machine
	propose       Propose
	workerTimeout time.Duration

	// term is the term in which this node leads, or 0. Everything below belongs
	// to that term and is discarded with it.
	term raft.Term
	// heard is when each worker incarnation last reported to this leader. A new
	// leader knows nothing, so it starts everyone's timeout from zero.
	heard    map[incarnation]time.Time
	lastStep time.Time
	placing  bool
	// proposed holds updates that are on their way through the log, so that the
	// next heartbeat does not propose them again.
	proposed map[any]bool
	// arrived holds, for workers that need it, the SentAt of the latest report that
	// is not being recorded yet.
	arrived  map[incarnation]time.Duration
	renewing bool
	// unreachable is when the wait for the end of an execution began, or the zero
	// time if it begins with the next Step.
	unreachable map[cluster.Execution]time.Time
}

type incarnation struct {
	worker string
	id     uint64
}

// New creates a controller. A zero timeout selects the default.
func New(m *cluster.Machine, workerTimeout time.Duration, propose Propose) *Controller {
	if workerTimeout == 0 {
		workerTimeout = DefaultWorkerTimeout
	}
	return &Controller{machine: m, propose: propose, workerTimeout: workerTimeout}
}

// Leading reports whether the latest Step saw this node as the leader.
func (c *Controller) Leading() bool { return c.term != 0 }

// Step does whatever is due. Call it at least every StepInterval, and after the
// state changed to avoid that delay.
func (c *Controller) Step(now time.Time, st raft.Status) {
	if st.Role != raft.Leader {
		c.term = 0
		return
	}
	if st.Term != c.term {
		c.term = st.Term
		c.heard = map[incarnation]time.Time{}
		c.proposed = map[any]bool{}
		c.placing = false
		c.arrived = map[incarnation]time.Duration{}
		c.renewing = false
		c.unreachable = map[cluster.Execution]time.Time{}
	} else if stall := now.Sub(c.lastStep); stall > c.workerTimeout/2 {
		// This process was suspended or starved. The workers may have reported all
		// along, so do not hold the silence against them.
		for w, at := range c.heard {
			c.heard[w] = at.Add(stall)
		}
	}
	c.lastStep = now

	c.renew()

	var lost []incarnation
	var dead []cluster.Execution
	var plan []cluster.Placement
	c.machine.Read(func(s *cluster.State) {
		lost = c.silent(now, s)
		dead = c.dead(now, s)
		// One plan at a time. Planning again before the previous plan is applied
		// would propose the same placements again.
		if !c.placing {
			plan = scheduler.Plan(s, maxPlacements)
		}
	})
	for _, w := range lost {
		c.proposeOnce([]any{w}, cluster.Command{Lost: &cluster.Lost{Worker: w.worker, Incarnation: w.id}})
	}
	for chunk := range slices.Chunk(dead, maxDead) {
		keys := make([]any, len(chunk))
		for i, e := range chunk {
			keys[i] = e
		}
		c.proposeOnce(keys, cluster.Command{Dead: chunk})
	}
	if len(plan) > 0 {
		c.placing = true
		c.proposeInTerm(cluster.Command{Place: plan}, func() { c.placing = false })
	}
}

// silent returns the workers whose timeout has passed.
func (c *Controller) silent(now time.Time, s *cluster.State) []incarnation {
	var lost []incarnation
	alive := map[incarnation]bool{}
	for _, w := range s.Workers() {
		if !w.Alive {
			continue
		}
		key := incarnation{w.Name, w.Incarnation}
		alive[key] = true
		if at, ok := c.heard[key]; !ok {
			c.heard[key] = now
		} else if now.Sub(at) >= c.workerTimeout {
			lost = append(lost, key)
		}
	}
	for key := range c.heard {
		if !alive[key] {
			delete(c.heard, key)
		}
	}
	return lost
}

// dead returns the executions on lost workers that must have ended by now.
//
// The wait has to begin after the loss was committed. Seeing it in the state proves
// that it was, but now was read before the state, and this process may have been
// suspended in between. So the wait begins with the Step after the one that saw it.
// A new leader begins again, because it cannot know how long others have waited.
//
// Time in which this machine sleeps may be missing from the wait, which only makes it
// longer.
func (c *Controller) dead(now time.Time, s *cluster.State) []cluster.Execution {
	var dead []cluster.Execution
	waiting := map[cluster.Execution]time.Time{}
	for _, id := range s.Unreachable() {
		job := s.Job(id.Job)
		e := cluster.Execution{Task: id, Epoch: job.Tasks[id.Index].Epoch}
		since, seen := c.unreachable[e]
		if seen && since.IsZero() {
			since = now
		}
		waiting[e] = since
		if !since.IsZero() && now.Sub(since) >= job.Spec.DeadAfter() {
			dead = append(dead, e)
		}
	}
	c.unreachable = waiting
	return dead
}

// renew records which reports have arrived. One command at a time carries those of
// all workers, so the load on the log does not grow with their number.
func (c *Controller) renew() {
	if c.renewing || len(c.arrived) == 0 {
		return
	}
	var command cluster.Command
	for w, at := range c.arrived {
		command.Renew = append(command.Renew, cluster.Renewal{Worker: w.worker, Incarnation: w.id, SentAt: at})
	}
	slices.SortFunc(command.Renew, func(a, b cluster.Renewal) int {
		return cmp.Or(cmp.Compare(a.Worker, b.Worker), cmp.Compare(a.Incarnation, b.Incarnation))
	})
	command.Renew = command.Renew[:min(len(command.Renew), maxRenewals)]
	for _, r := range command.Renew {
		delete(c.arrived, incarnation{r.Worker, r.Incarnation})
	}
	c.renewing = true
	c.proposeInTerm(command, func() { c.renewing = false })
}

// Heartbeat handles a worker's report. Only a leader may be given one, since only
// it can replicate the news.
func (c *Controller) Heartbeat(now time.Time, r cluster.WorkerReport) {
	if !c.Leading() {
		return
	}
	c.heard[incarnation{r.Worker, r.Incarnation}] = now
	var news []cluster.TaskReport
	c.machine.Read(func(s *cluster.State) {
		news = s.News(r)
		if s.NeedsRenewal(r.Worker, r.Incarnation) {
			c.arrived[incarnation{r.Worker, r.Incarnation}] = r.SentAt
		}
	})
	c.renew()

	for chunk := range slices.Chunk(news, maxTaskReports) {
		type update struct {
			task   cluster.TaskID
			epoch  uint64
			exited bool
		}
		var keys []any
		fresh := r
		fresh.Tasks = nil
		for _, t := range chunk {
			if u := (update{t.Task, t.Epoch, t.Exit != nil}); !c.proposed[u] {
				fresh.Tasks, keys = append(fresh.Tasks, t), append(keys, u)
			}
		}
		if len(fresh.Tasks) > 0 {
			c.proposeOnce(keys, cluster.Command{Report: &fresh})
		}
	}
}

// proposeOnce proposes a command and marks keys as proposed until its outcome is
// known. It does nothing if all keys are marked already.
func (c *Controller) proposeOnce(keys []any, command cluster.Command) {
	if !slices.ContainsFunc(keys, func(k any) bool { return !c.proposed[k] }) {
		return
	}
	for _, k := range keys {
		c.proposed[k] = true
	}
	c.proposeInTerm(command, func() {
		for _, k := range keys {
			delete(c.proposed, k)
		}
	})
}

// proposeInTerm drops the callback if it comes after the term in which the
// command was proposed, because Step has reset the bookkeeping by then.
func (c *Controller) proposeInTerm(command cluster.Command, done func()) {
	term := c.term
	c.propose(command, func() {
		if c.term == term {
			done()
		}
	})
}
