// Package raft implements the Raft consensus algorithm as a deterministic,
// single-threaded state machine.
//
// The core performs no I/O. It has no goroutines, locks, clocks, network or
// disk, and its only randomness is an injected generator. Inputs are Tick, Step
// and Propose. Outputs are collected in a Ready, which the driver must handle
// in this order:
//
//	rd, ok := r.Ready()
//	1. durably store rd.HardState, rd.Snapshot and rd.Entries   (persist)
//	2. send rd.Messages                                         (then send)
//	3. load rd.Snapshot into the state machine and
//	   apply rd.Committed to it                                 (then apply)
//	4. r.Advance(rd)
//
// Several inputs may be processed before one Ready. That is equivalent to
// handling them one at a time over a slower network: every message produced
// waits until the state it depends on, or a later state, is durable.
//
// Beyond the basic algorithm this package implements pre-vote, check-quorum,
// fast conflict backtracking, a no-op entry at the start of each term, and
// snapshots. The driver decides when to take a snapshot and passes it to Compact.
// Membership changes are not implemented.
package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// ErrNotLeader is returned by Propose on a node that is not the leader.
var ErrNotLeader = errors.New("raft: not the leader")

// Raft is one node's protocol state. It is not safe for concurrent use.
type Raft struct {
	id             NodeID
	peers          []NodeID // the other members, sorted
	electionTicks  int
	heartbeatTicks int
	maxEntries     int
	rng            *rand.Rand

	// Durable state. saved is the HardState the driver last confirmed.
	term  Term
	vote  NodeID
	saved HardState
	log   raftLog
	// snapshot is the latest one, taken here or received. installing is set
	// until the driver has stored and loaded a received one.
	snapshot   Snapshot
	installing bool

	// Volatile state.
	role   Role
	leader NodeID
	// electionElapsed counts ticks since a follower last heard from a leader or
	// granted a vote, since a candidate started its campaign, or since a leader
	// last checked that it still reaches a quorum.
	electionElapsed  int
	electionTimeout  int
	heartbeatElapsed int
	votes            map[NodeID]bool      // grants in the current campaign
	progress         map[NodeID]*progress // per-follower state, leader only

	msgs         []Message
	readyPending bool // a Ready was returned and not yet passed to Advance
}

// Ready is a batch of outputs. See the package comment for the contract.
type Ready struct {
	// HardState is non-nil if it changed and must be persisted.
	HardState *HardState
	// Snapshot, if not nil, was received from the leader. It replaces the state
	// machine and everything in storage; HardState is then set as well, and
	// Entries and Committed follow the snapshot.
	Snapshot *Snapshot
	// Entries must be persisted. If the stored log already has entries at or
	// after Entries[0].Index, they are obsolete and must be replaced.
	Entries []Entry
	// Messages must be sent only after HardState and Entries are durable.
	Messages []Message
	// Committed entries are to be applied in order, exactly once.
	Committed []Entry
}

// New creates a node from its recovered state, as a follower.
func New(cfg Config, state PersistentState) (*Raft, error) {
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	log, err := newLog(state.Snapshot.ID, state.Entries)
	if err != nil {
		return nil, err
	}
	if last := log.last(); last.Term > state.HardState.Term {
		return nil, fmt.Errorf("raft: log ends in term %d but the stored term is %d", last.Term, state.HardState.Term)
	}
	r := &Raft{
		id:             cfg.ID,
		electionTicks:  cfg.ElectionTicks,
		heartbeatTicks: cfg.HeartbeatTicks,
		maxEntries:     cfg.MaxEntriesPerMessage,
		rng:            cfg.Rand,
		term:           state.HardState.Term,
		vote:           state.HardState.Vote,
		saved:          state.HardState,
		log:            log,
		snapshot:       state.Snapshot,
		role:           Follower,
	}
	for _, p := range slices.Sorted(slices.Values(cfg.Peers)) {
		if p != cfg.ID {
			r.peers = append(r.peers, p)
		}
	}
	r.resetElectionTimer()
	return r, nil
}

// Tick advances logical time by one unit.
func (r *Raft) Tick() {
	r.mustBeAdvanced()
	r.electionElapsed++
	if r.role == Leader {
		r.tickLeader()
		return
	}
	if r.electionElapsed >= r.electionTimeout {
		r.startPreVote()
	}
}

// Propose appends a command to the leader's log and starts replicating it. The
// command is committed only once an entry with the returned identity appears in
// Ready.Committed. The caller must not modify data afterwards.
func (r *Raft) Propose(data []byte) (EntryID, error) {
	r.mustBeAdvanced()
	if r.role != Leader {
		return EntryID{}, ErrNotLeader
	}
	return r.appendAsLeader(EntryCommand, data), nil
}

// Step processes a message from another node. Messages may be lost, delayed,
// duplicated or reordered arbitrarily.
func (r *Raft) Step(m Message) {
	r.mustBeAdvanced()
	if m.To != r.id || !slices.Contains(r.peers, m.From) {
		return
	}

	if m.Term > r.term {
		r.becomeFollower(m.Term, None)
	}
	if m.Term < r.term {
		// The sender is behind. Answering a request tells it the current term;
		// a stale response carries no useful information.
		switch m.Type {
		case MsgPreVote:
			r.send(Message{Type: MsgPreVoteResponse, To: m.From, Reject: true})
		case MsgVote:
			r.send(Message{Type: MsgVoteResponse, To: m.From, Reject: true})
		case MsgAppend, MsgSnapshot:
			r.send(Message{Type: MsgAppendResponse, To: m.From, Reject: true})
		}
		return
	}

	// From here on m.Term == r.term.
	switch m.Type {
	case MsgPreVote:
		r.handlePreVote(m)
	case MsgPreVoteResponse:
		r.handlePreVoteResponse(m)
	case MsgVote:
		r.handleVote(m)
	case MsgVoteResponse:
		r.handleVoteResponse(m)
	case MsgAppend:
		r.handleAppend(m)
	case MsgAppendResponse:
		r.handleAppendResponse(m)
	case MsgSnapshot:
		r.handleSnapshot(m)
	}
}

// Ready returns the pending outputs, or false if there are none. After a true
// result no input may be given until Advance is called.
func (r *Raft) Ready() (Ready, bool) {
	r.mustBeAdvanced()
	rd := Ready{
		Entries:   r.log.slice(r.log.stable+1, r.log.lastIndex()),
		Messages:  r.msgs,
		Committed: r.log.slice(r.log.applied+1, r.log.commit),
	}
	if r.installing {
		snapshot := r.snapshot
		rd.Snapshot = &snapshot
	}
	if hs := r.hardState(); hs != r.saved || r.installing {
		rd.HardState = &hs
	}
	if rd.HardState == nil && len(rd.Entries) == 0 && len(rd.Messages) == 0 && len(rd.Committed) == 0 {
		return Ready{}, false
	}
	r.msgs = nil
	r.readyPending = true
	return rd, true
}

// Advance reports that rd was persisted, sent and applied. It may make new
// outputs available: the leader's own copy of an entry counts towards the
// commit quorum only from this point.
func (r *Raft) Advance(rd Ready) {
	if !r.readyPending {
		panic("raft: Advance without a matching Ready")
	}
	r.readyPending = false
	if rd.HardState != nil {
		r.saved = *rd.HardState
	}
	if rd.Snapshot != nil {
		r.installing = false
	}
	if n := len(rd.Entries); n > 0 {
		r.log.stable = rd.Entries[n-1].Index
	}
	if n := len(rd.Committed); n > 0 {
		r.log.applied = rd.Committed[n-1].Index
	}
	if r.role == Leader {
		r.maybeCommit()
	}
}

// Status returns a snapshot of the node's state.
func (r *Raft) Status() Status {
	return Status{
		ID:        r.id,
		Term:      r.term,
		Vote:      r.vote,
		Role:      r.role,
		Leader:    r.leader,
		LastIndex: r.log.lastIndex(),
		Commit:    r.log.commit,
		Applied:   r.log.applied,
		Base:      r.log.base,
		Snapshot:  r.snapshot.ID,
	}
}

// Compact replaces the applied prefix of the log by data, the state of the
// application after the last applied entry. It returns what storage must contain
// from now on. It may be called only when Ready has nothing to report.
//
// The latest keep entries of that prefix stay in memory, so that a follower which
// is only slightly behind does not need the whole snapshot.
func (r *Raft) Compact(data []byte, keep int) PersistentState {
	r.mustBeAdvanced()
	if r.log.stable != r.log.lastIndex() || r.log.applied != r.log.commit || r.hardState() != r.saved || r.installing {
		panic("raft: Compact with pending outputs")
	}
	at := r.log.applied
	t, _ := r.log.term(at)
	r.snapshot = Snapshot{ID: EntryID{Index: at, Term: t}, Data: data}
	if at > r.log.base.Index+Index(keep) {
		r.log.compactTo(at - Index(keep))
	}
	return PersistentState{HardState: r.saved, Snapshot: r.snapshot, Entries: r.log.slice(at+1, r.log.lastIndex())}
}

// Entries returns the log after Status().Base for inspection by tests. The caller
// must not modify it.
func (r *Raft) Entries() []Entry {
	return r.log.slice(r.log.base.Index+1, r.log.lastIndex())
}

func (r *Raft) hardState() HardState { return HardState{Term: r.term, Vote: r.vote} }

func (r *Raft) quorum() int { return (len(r.peers)+1)/2 + 1 }

func (r *Raft) send(m Message) {
	m.From = r.id
	m.Term = r.term
	r.msgs = append(r.msgs, m)
}

func (r *Raft) mustBeAdvanced() {
	if r.readyPending {
		panic("raft: input given between Ready and Advance")
	}
}
