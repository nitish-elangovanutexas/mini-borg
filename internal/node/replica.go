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
	// waiters holds proposals made here, by log index. One index can have
	// several: a leader may lose an entry, be re-elected and reuse the index.
	waiters map[raft.Index][]waiter
}

// NewReplica restores a replica from storage. The state machine must be empty:
// the log is replayed into it from the start as commits are rediscovered.
func NewReplica(cfg raft.Config, storage Storage, transport Transport, sm StateMachine) (*Replica, error) {
	core, err := raft.New(cfg, storage.State())
	if err != nil {
		return nil, err
	}
	return &Replica{
		raft:      core,
		storage:   storage,
		transport: transport,
		sm:        sm,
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
			return nil
		}
		// Persist before send. A vote or acknowledgement that a crash could take
		// back would let two leaders share a term or lose a committed entry.
		if rd.HardState != nil || len(rd.Entries) > 0 {
			if err := r.storage.Save(rd.HardState, rd.Entries); err != nil {
				return fmt.Errorf("node: persist: %w", err)
			}
		}
		for _, m := range rd.Messages {
			r.transport.Send(m)
		}
		for _, e := range rd.Committed {
			r.apply(e)
		}
		r.raft.Advance(rd)
	}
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
