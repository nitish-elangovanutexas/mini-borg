// Package sim is a deterministic simulator for the Raft implementation. It is
// only for tests; no binary may import it.
//
// One goroutine runs a whole cluster in virtual time. Every node runs the
// production driver (node.Replica), core and write-ahead log; only the network,
// the disk below the log and the clock are simulated. All randomness comes from
// one seeded generator, so a seed identifies an execution completely.
//
// A run has two phases. During the chaos phase, faults and clients act at random
// and safety is checked after every event. Then all faults stop, and the cluster
// must elect a leader, commit a new command and converge.
//
// What runs on top of the log is a workload. The key-value workload (kv.go,
// client.go) judges the log itself: its history must be linearizable. The
// scheduler workload (cluster.go) adds workers and users to the same nodes.
package sim

import (
	"container/heap"
	"errors"
	"fmt"
	"math/rand/v2"
	"runtime/debug"
	"slices"

	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wal"
)

// Virtual time is in microseconds.
const (
	ms     = int64(1000)
	second = 1000 * ms

	tickInterval   = 10 * ms
	electionTicks  = 20
	heartbeatTicks = 5
)

// Options are the fault settings of a run. They are derived from the seed, and
// each run enables only some faults: a schedule with everything enabled rarely
// gets far enough to reach deep states.
type Options struct {
	Nodes         int
	Chaos         int64 // length of the chaos phase
	MaxEntries    int   // per append message
	Drop          float64
	Duplicate     float64
	MaxDelay      int64 // usual one-way delay bound
	Straggle      float64
	FlushDelay    int64 // bound on how long inputs are batched before I/O
	Crashes       bool
	Partitions    bool
	FaultInterval int64
	// ElectionCrash is the chance that a node loses power shortly after it was
	// elected, or right after it granted a vote. Random timing almost never hits
	// these windows, and they are where the commit rule and vote persistence
	// matter.
	ElectionCrash float64
	// Churn is the chance that a new leader reaches few of the others, and
	// after a short time crashes or is reachable again. A series of such leaders
	// leaves entries of several terms on few nodes each, which is the state in
	// which the rules for elections and commits matter.
	Churn float64
	// Compaction is far more frequent than in production, so that short runs
	// contain many snapshots.
	Compaction node.Compaction
}

func randomOptions(rng *rand.Rand) Options {
	maybe := func(p, limit float64) float64 {
		if rng.Float64() < p {
			return rng.Float64() * limit
		}
		return 0
	}
	return Options{
		Nodes:         3 + 2*rng.IntN(2),
		Chaos:         8 * second,
		MaxEntries:    []int{1, 1, 2, 8, 64}[rng.IntN(5)],
		Drop:          maybe(0.6, 0.25),
		Duplicate:     maybe(0.6, 0.25),
		MaxDelay:      []int64{2 * ms, 20 * ms, 100 * ms}[rng.IntN(3)],
		Straggle:      maybe(0.5, 0.1),
		FlushDelay:    rng.Int64N(4) * ms,
		Crashes:       rng.IntN(4) != 0,
		Partitions:    rng.IntN(4) != 0,
		FaultInterval: 50*ms + rng.Int64N(600*ms),
		ElectionCrash: maybe(0.5, 0.6),
		Churn:         maybe(0.5, 1),
		Compaction: node.Compaction{
			Every: []int{0, 3, 10, 40}[rng.IntN(4)],
			Keep:  []int{0, 2, 10}[rng.IntN(3)],
		},
	}
}

// Stats counts what happened, to show that runs reach interesting states.
type Stats struct {
	Events, Leaders, Committed           int
	Crashes, CrashesDuringIO, TornWrites int
	CrashesDuringRecovery                int
	Partitions, OneWayPartitions         int
	Churned                              int // leaders
	Delivered, Dropped, Duplicated       int
	Truncations                          int // counts only logs that got shorter
	SnapshotsTaken, SnapshotsInstalled   int
	OpsCompleted, OpsUnknown             int
	OpsRejected, OpsRetried              int

	// Scheduler workload only.
	Jobs, ProcessesStarted, TasksUnplaced int
	WorkerCrashes, WorkerPartitions       int
	WorkerHangs, RackPartitions           int
	// Processes of jobs with a DisconnectTimeout, and how many reached it.
	MortalStarted, DisconnectKills int
	// How many of them were on a worker that was lost, and for how many the control
	// plane waited until they had to be dead.
	Unreachable, DeadAfterWait int
}

func (s *Stats) add(o Stats) {
	s.Events += o.Events
	s.Leaders += o.Leaders
	s.Committed += o.Committed
	s.Crashes += o.Crashes
	s.CrashesDuringIO += o.CrashesDuringIO
	s.CrashesDuringRecovery += o.CrashesDuringRecovery
	s.TornWrites += o.TornWrites
	s.Partitions += o.Partitions
	s.OneWayPartitions += o.OneWayPartitions
	s.Churned += o.Churned
	s.Delivered += o.Delivered
	s.Dropped += o.Dropped
	s.Duplicated += o.Duplicated
	s.Truncations += o.Truncations
	s.SnapshotsTaken += o.SnapshotsTaken
	s.SnapshotsInstalled += o.SnapshotsInstalled
	s.OpsCompleted += o.OpsCompleted
	s.OpsUnknown += o.OpsUnknown
	s.OpsRejected += o.OpsRejected
	s.OpsRetried += o.OpsRetried
	s.Jobs += o.Jobs
	s.ProcessesStarted += o.ProcessesStarted
	s.TasksUnplaced += o.TasksUnplaced
	s.WorkerCrashes += o.WorkerCrashes
	s.WorkerPartitions += o.WorkerPartitions
	s.WorkerHangs += o.WorkerHangs
	s.RackPartitions += o.RackPartitions
	s.MortalStarted += o.MortalStarted
	s.DisconnectKills += o.DisconnectKills
	s.Unreachable += o.Unreachable
	s.DeadAfterWait += o.DeadAfterWait
}

// workload is an application on top of the replicated log, with its clients. All
// its methods run on the simulator's only goroutine.
type workload interface {
	// start creates clients. The nodes are already running.
	start()
	// newApp returns the empty state machine of a starting node.
	newApp(n *simNode) app
	// probe is a harmless command that shows whether the log makes progress.
	probe() []byte
	// recoveryLimit is the time that settling may take once faults have stopped.
	recoveryLimit() int64
	// stopFaults ends the faults that the workload injects itself.
	stopFaults()
	// settled reports whether the workload has reached its liveness goal.
	settled() bool
	// verify judges the run after everything has settled.
	verify() error
}

// app is the state machine of one node incarnation.
type app interface {
	node.StateMachine
	// flushed runs after each flush of a live node.
	flushed()
}

// World is one simulated cluster with its clients.
type World struct {
	opts  Options
	rng   *rand.Rand
	now   int64
	queue eventQueue
	seq   uint64

	nodes     []*simNode
	cut       [][]bool // cut[from][to]: the directed link is down
	quiescing bool     // the chaos phase is over

	load  workload
	check *checker
	stats Stats
	err   error
	trace func(string)
}

type simNode struct {
	w       *World
	id      raft.NodeID
	disk    *disk
	replica *node.Replica // nil while crashed
	app     app
	applied raft.Index   // the state machine contains everything up to here
	stored  raft.Index   // the snapshot found on disk at the latest start
	ledTerm raft.Term    // latest term this node was seen leading
	checked checkedState // what the checker last saw of this node
	// onDisk is what the node will remember when it starts again. It is set while
	// the node is down.
	onDisk raft.PersistentState

	incarnation  int
	tick         int64 // this incarnation's tick length; clocks drift
	flushPending bool
	// ioBudget, if positive, is the number of I/O operations until the node
	// loses power. dead is set at that moment; the process notices only when an
	// operation fails, but nothing it does in between may have any effect.
	ioBudget int
	dead     bool
}

// Run executes one seed of a workload. trace, if not nil, receives a line per
// event.
func Run(newLoad func(*World) workload, seed uint64, trace func(string)) (stats Stats, err error) {
	rng := rand.New(rand.NewPCG(seed, 0))
	w := &World{
		opts:  randomOptions(rng),
		rng:   rng,
		check: newChecker(),
		trace: trace,
	}
	defer func() {
		if p := recover(); p != nil {
			stats, err = w.stats, fmt.Errorf("at %dus: panic: %v\n%s", w.now, p, debug.Stack())
		}
	}()
	w.tracef("options %+v", w.opts)
	w.load = newLoad(w)
	w.start()
	err = w.run()
	w.stats.Leaders = len(w.check.leaders)
	w.stats.Committed = len(w.check.committed)
	return w.stats, err
}

func (w *World) start() {
	for i := range w.opts.Nodes {
		n := &simNode{w: w, id: raft.NodeID(i + 1)}
		n.disk = newDisk(n.spendIO)
		w.nodes = append(w.nodes, n)
		w.cut = append(w.cut, make([]bool, w.opts.Nodes))
	}
	for _, n := range w.nodes {
		n.start()
	}
	w.load.start()
	if w.opts.Crashes || w.opts.Partitions {
		w.scheduleFault()
	}
}

func (w *World) run() error {
	if err := w.runUntil(w.opts.Chaos, func() bool { return false }); err != nil {
		return err
	}
	w.stopFaults()

	// Liveness: with a healthy network the cluster must accept a new command and
	// all nodes must reach the same state.
	accepted := false
	w.proposeUntilAccepted(&accepted)
	recovered := func() bool { return accepted && w.load.settled() && w.converged() }
	limit := w.load.recoveryLimit()
	if err := w.runUntil(w.now+limit, recovered); err != nil {
		return err
	}
	if !recovered() {
		return fmt.Errorf("liveness: no recovery within %ds after faults stopped (command accepted: %v): %s",
			limit/second, accepted, w.describe())
	}
	return w.load.verify()
}

func (w *World) runUntil(deadline int64, stop func() bool) error {
	for len(w.queue) > 0 && w.queue[0].at <= deadline && !stop() {
		e := heap.Pop(&w.queue).(event)
		w.now = e.at
		w.stats.Events++
		e.run()
		if w.err != nil {
			return fmt.Errorf("at %dus: %w", w.now, w.err)
		}
	}
	return nil
}

func (w *World) stopFaults() {
	w.quiescing = true
	w.tracef("faults stop")
	for from := range w.cut {
		clear(w.cut[from])
	}
	for _, n := range w.nodes {
		n.ioBudget = 0
		if n.replica == nil {
			n.start()
		}
	}
	w.load.stopFaults()
}

func (w *World) proposeUntilAccepted(accepted *bool) {
	if *accepted {
		return
	}
	for _, n := range w.nodes {
		if n.replica != nil && n.replica.Status().Role == raft.Leader {
			w.propose(n, w.load.probe(), func(res node.Result) {
				if res.Err == nil {
					*accepted = true
				}
			})
		}
	}
	w.after(100*ms, func() { w.proposeUntilAccepted(accepted) })
}

func (w *World) converged() bool {
	first := w.nodes[0].replica.Status()
	for _, n := range w.nodes {
		st := n.replica.Status()
		if n.flushPending {
			return false // a received snapshot counts as applied, but is not loaded yet
		}
		if st.Applied != st.LastIndex || st.Applied != first.Applied || st.Term != first.Term {
			return false
		}
	}
	return true
}

func (w *World) describe() string {
	var s string
	for _, n := range w.nodes {
		if n.replica != nil {
			s += fmt.Sprintf("\n  %+v", n.replica.Status())
		}
	}
	return s
}

func (w *World) fail(err error) {
	if w.err == nil {
		w.err = err
	}
}

func (w *World) tracef(format string, args ...any) {
	if w.trace != nil {
		w.trace(fmt.Sprintf("%9dus  ", w.now) + fmt.Sprintf(format, args...))
	}
}

// between returns a random duration in [lo, hi].
func (w *World) between(lo, hi int64) int64 { return lo + w.rng.Int64N(hi-lo+1) }

func (w *World) chance(p float64) bool { return p > 0 && w.rng.Float64() < p }

// Nodes.

func (n *simNode) start() {
	n.incarnation++
	n.dead = false
	n.flushPending = false
	n.applied = 0
	n.app = n.w.load.newApp(n)
	n.tick = n.w.between(tickInterval*8/10, tickInterval*12/10)

	// Sometimes lose power again during recovery or soon after it. Recovery
	// itself writes when it discards a torn frame.
	if n.w.opts.Crashes && !n.w.quiescing && n.w.rng.IntN(8) == 0 {
		n.ioBudget = 1 + n.w.rng.IntN(3)
	}
	log, err := wal.New(n.disk)
	if err != nil {
		if errors.Is(err, errPowerLoss) {
			n.w.stats.CrashesDuringRecovery++
			n.crash()
			return
		}
		n.w.fail(fmt.Errorf("node %d cannot recover: %w", n.id, err))
		return
	}
	n.stored = log.State().Snapshot.ID.Index
	var peers []raft.NodeID
	for _, p := range n.w.nodes {
		peers = append(peers, p.id)
	}
	n.replica, err = node.NewReplica(raft.Config{
		ID:                   n.id,
		Peers:                peers,
		ElectionTicks:        electionTicks,
		HeartbeatTicks:       heartbeatTicks,
		MaxEntriesPerMessage: n.w.opts.MaxEntries,
		Rand:                 rand.New(rand.NewPCG(n.w.rng.Uint64(), 0)),
	}, n.w.opts.Compaction, log, n, n)
	if err != nil {
		n.w.fail(fmt.Errorf("node %d cannot start: %w", n.id, err))
		return
	}
	n.w.tracef("node %d starts: %+v", n.id, n.replica.Status())
	n.observe()
	n.scheduleTick(n.incarnation)
}

func (n *simNode) scheduleTick(incarnation int) {
	n.w.after(n.tick, func() {
		if n.replica == nil || n.incarnation != incarnation {
			return
		}
		n.input(func(r *node.Replica) { r.Tick() })
		n.scheduleTick(incarnation)
	})
}

// input runs one input against a live replica, checks the result and arranges
// for a flush. Inputs that arrive before the flush share it.
func (n *simNode) input(f func(*node.Replica)) {
	f(n.replica)
	n.observe()
	if n.flushPending {
		return
	}
	n.flushPending = true
	incarnation := n.incarnation
	n.w.after(n.w.between(0, n.w.opts.FlushDelay), func() {
		if n.replica != nil && n.incarnation == incarnation {
			n.flushPending = false
			n.flush()
		}
	})
}

func (n *simNode) flush() {
	err := n.replica.Flush()
	switch {
	case n.dead:
		n.w.stats.CrashesDuringIO++
		n.crash()
	case err != nil:
		n.w.fail(fmt.Errorf("node %d: %w", n.id, err))
	default:
		n.observe()
		if err := n.w.check.allApplied(n.id, n.applied, n.replica.Status().Applied); err != nil {
			n.w.fail(err)
		}
		n.app.flushed()
	}
}

// checkedState identifies the inputs of a check. Log entries are immutable, so
// the same slice of the same length has the same content.
type checkedState struct {
	status    raft.Status
	first     *raft.Entry
	committed int // cluster-wide
}

func (n *simNode) observe() {
	st, log := n.replica.Status(), n.replica.Entries()
	now := checkedState{status: st, committed: len(n.w.check.committed)}
	if len(log) > 0 {
		now.first = &log[0]
	}
	if now == n.checked {
		return // most ticks change nothing
	}
	if n.checked.status.LastIndex > st.LastIndex {
		n.w.stats.Truncations++
	}
	n.checked = now
	if err := n.w.check.observe(st, log); err != nil {
		n.w.fail(err)
	} else if len(n.w.check.committed) > now.committed {
		if err := n.w.check.commitIsFinal(n.w.logs()); err != nil {
			n.w.fail(err)
		}
	}
	if st.Role == raft.Leader && st.Term > n.ledTerm {
		n.ledTerm = st.Term
		n.w.tracef("node %d leads term %d", n.id, st.Term)
		if !n.w.quiescing && n.w.chance(n.w.opts.ElectionCrash) {
			n.ioBudget = 1 + n.w.rng.IntN(20)
		}
		if !n.w.quiescing && n.w.chance(n.w.opts.Churn) {
			n.churn()
		}
	}
}

func (n *simNode) churn() {
	links := n.w.cut[n.id-1]
	for to := range links {
		if to != int(n.id-1) && n.w.rng.IntN(4) != 0 {
			links[to] = true
		}
	}
	n.w.stats.Churned++
	n.w.tracef("churn: cut links %v", n.w.cutLinks())
	incarnation, crash := n.incarnation, n.w.opts.Crashes && n.w.rng.IntN(2) == 0
	n.w.after(n.w.between(0, 300*ms), func() {
		if n.w.quiescing {
			return
		}
		clear(links)
		if crash && n.replica != nil && n.incarnation == incarnation {
			n.crash()
		}
	})
}

// logs returns the log of every node, whether it is up or not.
func (w *World) logs() []logView {
	var logs []logView
	for _, n := range w.nodes {
		if n.replica != nil {
			logs = append(logs, logView{n.id, n.replica.Status().Base, n.replica.Entries()})
		} else {
			logs = append(logs, logView{n.id, n.onDisk.Snapshot.ID, n.onDisk.Entries})
		}
	}
	return logs
}

// spendIO counts one I/O operation and reports whether the power is off.
func (n *simNode) spendIO() bool {
	if n.ioBudget > 0 {
		n.ioBudget--
		if n.ioBudget == 0 {
			n.dead = true
		}
	}
	return n.dead
}

func (n *simNode) crash() {
	torn := n.disk.crash(n.w.rng)
	n.w.stats.Crashes++
	if torn {
		n.w.stats.TornWrites++
	}
	n.w.tracef("node %d crashes (unsynced data left: %v)", n.id, torn)
	n.replica = nil
	n.checked = checkedState{}
	var err error
	if n.onDisk, err = n.disk.recoverable(); err != nil {
		n.w.fail(fmt.Errorf("node %d will not recover: %w", n.id, err))
	}
	n.dead = false
	n.ioBudget = 0

	// Quick restarts matter: they return a node to an election it already took
	// part in, which is when a forgotten vote does harm.
	downtime := n.w.between(0, 1500*ms)
	if n.w.rng.IntN(2) == 0 {
		downtime = n.w.between(0, 5*ms)
	}
	n.w.after(downtime, func() {
		if n.replica == nil {
			n.start()
		}
	})
}

// Apply implements node.StateMachine.
func (n *simNode) Apply(e raft.Entry) any {
	out := n.app.Apply(e)
	if err := n.w.check.onApply(n.id, n.applied, e, out); err != nil {
		n.w.fail(err)
	}
	n.applied = e.Index
	return out
}

// Snapshot implements node.StateMachine.
func (n *simNode) Snapshot() []byte {
	data := n.app.Snapshot()
	at := n.replica.Status().Applied
	n.w.stats.SnapshotsTaken++
	n.w.tracef("node %d takes a snapshot at %d", n.id, at)
	if err := n.w.check.onSnapshot(n.id, at, data); err != nil {
		n.w.fail(err)
	}
	return data
}

// Restore implements node.StateMachine. The snapshot comes from this node's disk
// at the start and from the leader later.
func (n *simNode) Restore(data []byte) error {
	at := n.stored
	if n.replica != nil {
		at = n.replica.Status().Snapshot.Index
		n.w.stats.SnapshotsInstalled++
	}
	if err := n.w.check.onRestore(n.id, n.applied, at, data); err != nil {
		n.w.fail(err)
	}
	n.w.tracef("node %d restores the snapshot at %d", n.id, at)
	n.applied = at
	return n.app.Restore(data)
}

// propose hands a client request to a node. Requests to a crashed node are lost,
// and so are responses that a node produces after its power failed.
func (w *World) propose(n *simNode, data []byte, done func(node.Result)) {
	if n.replica == nil {
		return
	}
	n.input(func(r *node.Replica) {
		err := r.Propose(data, func(res node.Result) {
			if !n.dead {
				done(res)
			}
		})
		if err != nil {
			done(node.Result{Err: err})
		}
	})
}

// Network.

// Send implements node.Transport.
func (n *simNode) Send(m raft.Message) {
	if n.spendIO() {
		return
	}
	w := n.w
	if m.Type == raft.MsgVoteResponse && !m.Reject && !w.quiescing && w.chance(w.opts.ElectionCrash) {
		n.dead = true // after this message leaves
	}
	w.transmit(w.cut[m.From-1][m.To-1], func() string { return messageTrace(m).String() }, func() bool {
		n := w.nodes[m.To-1]
		if n.replica == nil {
			return false
		}
		n.input(func(r *node.Replica) { r.Step(m) })
		return true
	})
}

// transmit sends a message over an unreliable link: it may be lost, duplicated
// or delayed. Messages overtake each other, and stragglers can arrive long after a
// partition healed or a leader changed. deliver reports whether the receiver was
// up.
func (w *World) transmit(cut bool, describe func() string, deliver func() bool) {
	if cut || (!w.quiescing && w.chance(w.opts.Drop)) {
		w.stats.Dropped++
		w.tracef("lost      %s", lazy(describe))
		return
	}
	w.deliverLater(describe, deliver)
	if !w.quiescing && w.chance(w.opts.Duplicate) {
		w.stats.Duplicated++
		w.deliverLater(describe, deliver)
	}
}

func (w *World) deliverLater(describe func() string, deliver func() bool) {
	delay := w.between(100, w.opts.MaxDelay)
	if !w.quiescing && w.chance(w.opts.Straggle) {
		delay = w.between(w.opts.MaxDelay, 1500*ms)
	}
	w.after(delay, func() {
		w.tracef("delivered %s", lazy(describe))
		if deliver() {
			w.stats.Delivered++
		} else {
			w.stats.Dropped++
		}
	})
}

// lazy formats a message only when a trace line is actually printed.
type lazy func() string

func (l lazy) String() string { return l() }

type messageTrace raft.Message

func (m messageTrace) String() string {
	s := fmt.Sprintf("%d->%d %v term=%d prev=%d/%d", m.From, m.To, m.Type, m.Term, m.Prev.Index, m.Prev.Term)
	switch m.Type {
	case raft.MsgAppend:
		var ids []raft.EntryID
		for _, e := range m.Entries {
			ids = append(ids, e.ID())
		}
		return s + fmt.Sprintf(" entries=%v commit=%d", ids, m.Commit)
	case raft.MsgSnapshot:
		return s + fmt.Sprintf(" snapshot=%d/%d", m.Snapshot.ID.Index, m.Snapshot.ID.Term)
	case raft.MsgAppendResponse:
		return s + fmt.Sprintf(" reject=%v match=%d conflict=%v", m.Reject, m.Match, m.Conflict)
	default:
		return s + fmt.Sprintf(" reject=%v", m.Reject)
	}
}

// Faults.

func (w *World) scheduleFault() {
	w.after(w.between(0, 2*w.opts.FaultInterval), func() {
		if w.quiescing {
			return
		}
		if w.opts.Crashes && (!w.opts.Partitions || w.rng.IntN(2) == 0) {
			w.injectCrash()
		} else {
			w.injectPartition()
		}
		w.scheduleFault()
	})
}

// victim picks a node, favouring leaders because their failures matter most.
func (w *World) victim() *simNode {
	if w.rng.IntN(2) == 0 {
		var leaders []*simNode
		for _, n := range w.nodes {
			if n.replica != nil && n.replica.Status().Role == raft.Leader {
				leaders = append(leaders, n)
			}
		}
		if len(leaders) > 0 {
			return leaders[w.rng.IntN(len(leaders))]
		}
	}
	return w.nodes[w.rng.IntN(len(w.nodes))]
}

func (w *World) injectCrash() {
	n := w.victim()
	if n.replica == nil || n.ioBudget > 0 {
		return
	}
	if w.rng.IntN(3) == 0 {
		n.crash()
		return
	}
	// Lose power in the middle of upcoming I/O: during a write, between write
	// and sync, between sync and send, or after only some sends.
	n.ioBudget = 1 + w.rng.IntN(8)
}

func (w *World) injectPartition() {
	for from := range w.cut {
		clear(w.cut[from])
	}
	n := len(w.nodes)
	cutBetween := func(side func(int) bool, bothWays bool) {
		for from := range n {
			for to := range n {
				if side(from) && !side(to) {
					w.cut[from][to] = true
					w.cut[to][from] = w.cut[to][from] || bothWays
				}
			}
		}
	}
	victim := int(w.victim().id - 1)
	switch w.rng.IntN(5) {
	case 0: // heal
		w.tracef("partition heals")
		return
	case 1: // isolate one node
		cutBetween(func(i int) bool { return i == victim }, true)
	case 2: // split into two groups
		group := make([]bool, n)
		for i := range group {
			group[i] = w.rng.IntN(2) == 0
		}
		cutBetween(func(i int) bool { return group[i] }, true)
	case 3: // one node can only receive, or can only send
		w.stats.OneWayPartitions++
		if w.rng.IntN(2) == 0 {
			cutBetween(func(i int) bool { return i == victim }, false)
		} else {
			cutBetween(func(i int) bool { return i != victim }, false)
		}
	case 4: // random directed links fail
		w.stats.OneWayPartitions++
		for from := range n {
			for to := range n {
				w.cut[from][to] = from != to && w.rng.IntN(3) == 0
			}
		}
	}
	w.stats.Partitions++
	w.tracef("partition: cut links %v", w.cutLinks())
}

func (w *World) cutLinks() []string {
	var links []string
	for from := range w.cut {
		for to, cut := range w.cut[from] {
			if cut {
				links = append(links, fmt.Sprintf("%d->%d", from+1, to+1))
			}
		}
	}
	return slices.Clip(links)
}

// Events.

type event struct {
	at  int64
	seq uint64 // breaks ties in scheduling order
	run func()
}

type eventQueue []event

func (q eventQueue) Len() int { return len(q) }
func (q eventQueue) Less(i, j int) bool {
	return q[i].at < q[j].at || (q[i].at == q[j].at && q[i].seq < q[j].seq)
}
func (q eventQueue) Swap(i, j int) { q[i], q[j] = q[j], q[i] }
func (q *eventQueue) Push(x any)   { *q = append(*q, x.(event)) }
func (q *eventQueue) Pop() any {
	old := *q
	e := old[len(old)-1]
	old[len(old)-1] = event{}
	*q = old[:len(old)-1]
	return e
}

func (w *World) after(d int64, run func()) {
	w.seq++
	heap.Push(&w.queue, event{at: w.now + d, seq: w.seq, run: run})
}
