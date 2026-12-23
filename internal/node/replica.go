// Package node drives the Raft core: it connects the pure state machine in
// internal/raft to storage, a network, a clock and an application.
//
// It has two layers. Replica is synchronous and owns the order persist, send,
// apply. Node adds the goroutine, ticker and channels around it. The simulator
// runs Replica directly, so the code that decides that order in production is
// the code under test.
package node

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// Storage makes Raft state durable. wal.WAL implements it.
type Storage interface {
	// State returns the state recovered at startup.
	State() raft.PersistentState
	// Save must not return nil until the data would survive a crash. Entries
	// replace any stored entries at the same or later indexes. After an error
	// the replica stops and never calls Save again.
	Save(hs *raft.HardState, entries []raft.Entry) error
	// SaveSnapshot atomically replaces everything stored. The same rules apply.
	SaveSnapshot(state raft.PersistentState) error
}

// Transport sends messages to peers.
type Transport interface {
	// Send must not block. It may drop, delay, duplicate or reorder messages.
	Send(m raft.Message)
}

// StateMachine is the replicated application. Every replica applies the same
// commands in the same order, so Apply must be deterministic.
type StateMachine interface {
	// Apply executes a committed command. The returned value goes to the
	// proposer if it is waiting on this replica.
	Apply(e raft.Entry) any
	// Snapshot serialises the state after the latest applied command. Replicas in
	// the same state must return the same bytes.
	Snapshot() []byte
	// Restore replaces the state by a snapshot.
	Restore(snapshot []byte) error
}

// Compaction says when a replica replaces applied log entries by a snapshot.
type Compaction struct {
	// Every is the number of entries between snapshots; 0 disables them.
	Every int
	// Keep is the number of applied entries that stay in memory for followers
	// that are slightly behind.
	Keep int
}

// MaxCommandSize bounds one command. With the default batch limit it keeps a
// full append message below gRPC's default 4 MiB receive limit.
const MaxCommandSize = 32 << 10

var (
	// ErrCommandTooLarge is returned for commands above MaxCommandSize.
	ErrCommandTooLarge = fmt.Errorf("node: command exceeds %d bytes", MaxCommandSize)
	// ErrSuperseded means another entry was committed in the command's place.
	// The command was not and never will be applied, so retrying is safe.
	ErrSuperseded = errors.New("node: command was superseded after a leader change")
)

// Result is the outcome of a proposal.
type Result struct {
	ID    raft.EntryID
	Value any // what StateMachine.Apply returned
	Err   error
}

type waiter struct {
	term raft.Term
	done func(Result)
}

// Replica is one cluster member without concurrency. Inputs only change memory;
// Flush performs the resulting I/O.
type Replica struct {
	raft      *raft.Raft
	storage   Storage
	transport Transport
	sm        StateMachine
	compact   Compaction
	// waiters holds proposals made here, by log index. One index can have
	// several: a leader may lose an entry, be re-elected and reuse the index.
	waiters map[raft.Index][]waiter
}

// NewReplica restores a replica from storage. The state machine must be empty: it
// is loaded from the snapshot, and the log is replayed into it as commits are
// rediscovered.
func NewReplica(cfg raft.Config, c Compaction, storage Storage, transport Transport, sm StateMachine) (*Replica, error) {
	state := storage.State()
	core, err := raft.New(cfg, state)
	if err != nil {
		return nil, err
	}
	if state.Snapshot.ID.Index > 0 {
		if err := sm.Restore(state.Snapshot.Data); err != nil {
			return nil, fmt.Errorf("node: restore snapshot %+v: %w", state.Snapshot.ID, err)
		}
	}
	return &Replica{
		raft:      core,
		storage:   storage,
		transport: transport,
		sm:        sm,
		compact:   c,
		waiters:   map[raft.Index][]waiter{},
	}, nil
}

// Tick advances logical time.
func (r *Replica) Tick() { r.raft.Tick() }

// Step handles a message from a peer.
func (r *Replica) Step(m raft.Message) { r.raft.Step(m) }

// Propose starts replicating a command. If it returns an error, the command has
// no effect. Otherwise done is called from a later Flush, once the outcome is
// known. It may never be called, for example if this replica loses contact with
// the majority or crashes; the command may then still take effect.
func (r *Replica) Propose(data []byte, done func(Result)) error {
	if len(data) > MaxCommandSize {
		return ErrCommandTooLarge
	}
	id, err := r.raft.Propose(data)
	if err != nil {
		return err
	}
	r.waiters[id.Index] = append(r.waiters[id.Index], waiter{term: id.Term, done: done})
	return nil
}

// Flush persists, sends and applies everything the core has produced. After an
// error the replica must be discarded, because its memory may be ahead of what
// is durable.
func (r *Replica) Flush() error {
	for {
		rd, ok := r.raft.Ready()
		if !ok {
			return r.compactIfDue()
		}
		// Persist before send. A vote or acknowledgement that a crash could take
		// back would let two leaders share a term or lose a committed entry.
		if rd.Snapshot != nil {
			state := raft.PersistentState{HardState: *rd.HardState, Snapshot: *rd.Snapshot, Entries: rd.Entries}
			if err := r.storage.SaveSnapshot(state); err != nil {
				return fmt.Errorf("node: persist snapshot: %w", err)
			}
		} else if rd.HardState != nil || len(rd.Entries) > 0 {
			if err := r.storage.Save(rd.HardState, rd.Entries); err != nil {
				return fmt.Errorf("node: persist: %w", err)
			}
		}
		for _, m := range rd.Messages {
			r.transport.Send(m)
		}
		if rd.Snapshot != nil {
			if err := r.restore(*rd.Snapshot); err != nil {
				return err
			}
		}
		for _, e := range rd.Committed {
			r.apply(e)
		}
		r.raft.Advance(rd)
	}
}

func (r *Replica) restore(s raft.Snapshot) error {
	if err := r.sm.Restore(s.Data); err != nil {
		return fmt.Errorf("node: restore snapshot %+v: %w", s.ID, err)
	}
	// The snapshot does not tell which commands led to it. The order is fixed so
	// that the simulator stays deterministic.
	for _, i := range slices.Sorted(maps.Keys(r.waiters)) {
		if i > s.ID.Index {
			break
		}
		for _, w := range r.waiters[i] {
			w.done(Result{Err: ErrUnknownOutcome})
		}
		delete(r.waiters, i)
	}
	return nil
}

// compactIfDue takes a snapshot when enough entries have been applied since the
// last one. The node does nothing else meanwhile, so the state must stay small.
func (r *Replica) compactIfDue() error {
	st := r.raft.Status()
	if r.compact.Every == 0 || st.Applied < st.Snapshot.Index+raft.Index(r.compact.Every) {
		return nil
	}
	if err := r.storage.SaveSnapshot(r.raft.Compact(r.sm.Snapshot(), r.compact.Keep)); err != nil {
		return fmt.Errorf("node: persist snapshot: %w", err)
	}
	return nil
}

func (r *Replica) apply(e raft.Entry) {
	var value any
	if e.Type == raft.EntryCommand {
		value = r.sm.Apply(e)
	}
	for _, w := range r.waiters[e.Index] {
		if w.term == e.Term {
			w.done(Result{ID: e.ID(), Value: value})
		} else {
			w.done(Result{Err: ErrSuperseded})
		}
	}
	delete(r.waiters, e.Index)
}

// Status returns the core's status.
func (r *Replica) Status() raft.Status { return r.raft.Status() }

// Entries returns the core's log for inspection by tests.
func (r *Replica) Entries() []raft.Entry { return r.raft.Entries() }
