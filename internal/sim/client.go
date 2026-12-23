package sim

import (
	"errors"
	"fmt"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

const (
	clientKeys     = 3
	clientOps      = 25 // per client
	clientTimeout  = 700 * ms
	clientMaxThink = 250 * ms
	// checkTimeout bounds porcupine's search in real time. Reaching it fails the
	// run instead of passing it unchecked.
	checkTimeout = time.Minute
)

// operation is one client request and everything known about its outcome.
type operation struct {
	client int
	in     kvInput
	call   int64

	outcome  outcome
	returned int64    // outcomeKnown only
	out      kvOutput // outcomeKnown only

	applied   bool // some replica applied it
	appliedAt int64
}

type outcome uint8

const (
	// outcomeUnknown: no response before the client gave up or the run ended.
	outcomeUnknown outcome = iota
	outcomeKnown
	// outcomeRejected: the node promised that the command never takes effect.
	outcomeRejected
)

// client issues one operation at a time. It never retries, so each operation is
// proposed at most once.
type client struct {
	w       *World
	load    *kvWorkload
	id      int
	target  raft.NodeID
	ops     int
	pending *operation
}

func (c *client) think() {
	if c.ops < clientOps && !c.w.quiescing {
		c.w.after(c.w.between(0, clientMaxThink), c.invoke)
	}
}

func (c *client) invoke() {
	if c.w.quiescing {
		return
	}
	c.ops++
	w := c.w
	in := kvInput{Op: len(c.load.ops), Key: fmt.Sprintf("k%d", w.rng.IntN(clientKeys))}
	unique := fmt.Sprintf("%d.%d;", c.id, c.ops)
	switch w.rng.IntN(5) {
	case 0, 1:
		in.Kind = opGet
	case 2:
		in.Kind, in.Value = opPut, unique
	case 3:
		in.Kind, in.Value = opAppend, unique
	case 4:
		in.Kind, in.Value, in.Expect = opCAS, unique, c.load.lastValue[in.Key]
	}

	op := &operation{client: c.id, in: in, call: w.now}
	c.load.ops = append(c.load.ops, op)
	c.pending = op
	w.tracef("client %d -> node %d: %v", c.id, c.target, in)
	target := w.nodes[c.target-1]
	w.after(w.between(0, 5*ms), func() {
		w.propose(target, in.encode(), func(res node.Result) {
			w.after(w.between(0, 5*ms), func() { c.finish(op, res) })
		})
	})
	w.after(clientTimeout, func() { c.timeout(op) })
}

func (c *client) finish(op *operation, res node.Result) {
	if c.pending != op {
		return // already timed out
	}
	if errors.Is(res.Err, node.ErrUnknownOutcome) {
		return // as if there were no answer
	}
	c.pending = nil
	if res.Err != nil {
		if !errors.Is(res.Err, raft.ErrNotLeader) && !errors.Is(res.Err, node.ErrSuperseded) {
			c.w.fail(fmt.Errorf("client %d: unexpected error: %w", c.id, res.Err))
		}
		op.outcome = outcomeRejected
		c.w.stats.OpsRejected++
		c.w.tracef("client %d: %v", c.id, res.Err)
		c.redirect()
	} else {
		op.outcome, op.returned, op.out = outcomeKnown, c.w.now, res.Value.(kvOutput)
		c.load.lastValue[op.in.Key] = op.out.Value
		c.w.stats.OpsCompleted++
		c.w.tracef("client %d <- %q", c.id, op.out.Value)
	}
	c.think()
}

func (c *client) timeout(op *operation) {
	if c.pending != op {
		return
	}
	c.pending = nil
	c.w.stats.OpsUnknown++
	c.w.tracef("client %d: timeout", c.id)
	c.redirect()
	c.think()
}

// redirect picks another node: usually one that knows the leader, sometimes a
// random one, so that stale leaders also receive requests.
func (c *client) redirect() {
	w := c.w
	n := w.nodes[w.rng.IntN(len(w.nodes))]
	c.target = n.id
	if n.replica != nil && w.rng.IntN(4) != 0 {
		if l := n.replica.Status().Leader; l != raft.None {
			c.target = l
		}
	}
}

// checkLinearizable judges the history once the cluster has converged.
//
// Clients do not know what became of an operation that timed out. Treating it as
// concurrent with everything that follows is sound but makes the search
// exponential. After convergence the replicas tell: if nobody applied it, it had
// no effect, and otherwise it took effect no later than its first application.
// Using that makes the check stricter, never weaker.
func (l *kvWorkload) checkLinearizable() error {
	var history []porcupine.Operation
	for _, op := range l.ops {
		h := porcupine.Operation{ClientId: op.client, Input: op.in, Call: op.call}
		switch {
		case op.outcome == outcomeKnown:
			h.Return, h.Output = op.returned, op.out
		case op.outcome == outcomeRejected && op.applied:
			return fmt.Errorf("client %d was told that %v has no effect, but it was applied", op.client, op.in)
		case op.applied:
			h.Return, h.Output = op.appliedAt, kvOutput{Unknown: true}
		default:
			continue
		}
		history = append(history, h)
	}
	switch porcupine.CheckOperationsTimeout(kvModel, history, checkTimeout) {
	case porcupine.Ok:
		return nil
	case porcupine.Unknown:
		return fmt.Errorf("linearizability check of %d operations did not finish", len(history))
	default:
		return fmt.Errorf("history of %d operations is not linearizable", len(history))
	}
}
