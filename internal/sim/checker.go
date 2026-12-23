package sim

import (
	"fmt"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// checker verifies the safety properties of Figure 3 of the Raft paper. It sees
// every node after every event and remembers what it saw, so a property that is
// broken only between nodes that never coexisted, or only for an instant, is
// still caught.
type checker struct {
	leaders map[raft.Term]raft.NodeID
	entries map[raft.EntryID]entryFacts
	// committed[i] is the entry at index i+1 with the term in which some node
	// first considered it committed.
	committed []committedEntry
	applied   map[raft.Index]raft.EntryID
}

type entryFacts struct {
	prev raft.Term // term of the preceding entry
	typ  raft.EntryType
	data string
}

type committedEntry struct {
	id raft.EntryID
	in raft.Term
}

func newChecker() *checker {
	return &checker{
		leaders: map[raft.Term]raft.NodeID{},
		entries: map[raft.EntryID]entryFacts{},
		applied: map[raft.Index]raft.EntryID{},
	}
}

// observe checks one node's state after an event.
func (c *checker) observe(st raft.Status, log []raft.Entry) error {
	if st.Role == raft.Leader {
		if other, ok := c.leaders[st.Term]; ok && other != st.ID {
			return fmt.Errorf("election safety: nodes %d and %d both led term %d", other, st.ID, st.Term)
		}
		c.leaders[st.Term] = st.ID
	}

	// Log matching says that an (index, term) pair identifies the entry and all
	// entries before it. That holds for all logs if every pair ever seen always
	// has the same content and the same predecessor.
	prev := raft.Term(0)
	for i, e := range log {
		if e.Index != raft.Index(i+1) {
			return fmt.Errorf("node %d stores index %d at position %d", st.ID, e.Index, i+1)
		}
		seen, ok := c.entries[e.ID()]
		if !ok {
			c.entries[e.ID()] = entryFacts{prev: prev, typ: e.Type, data: string(e.Data)}
		} else if seen.prev != prev || seen.typ != e.Type || seen.data != string(e.Data) {
			return fmt.Errorf("log matching: node %d has entry %+v after term %d; it was first seen as %+v",
				st.ID, e.ID(), prev, seen)
		}
		prev = e.Term
	}

	if st.Commit > raft.Index(len(log)) {
		return fmt.Errorf("node %d committed %d of only %d entries", st.ID, st.Commit, len(log))
	}
	for i, e := range log[:st.Commit] {
		if i == len(c.committed) {
			c.committed = append(c.committed, committedEntry{id: e.ID(), in: st.Term})
		} else if c.committed[i].id != e.ID() {
			return fmt.Errorf("state machine safety: node %d committed %+v, but %+v was committed before",
				st.ID, e.ID(), c.committed[i].id)
		}
	}

	if st.Role == raft.Leader {
		for i, ce := range c.committed {
			if ce.in < st.Term && (i >= len(log) || log[i].ID() != ce.id) {
				return fmt.Errorf("leader completeness: node %d leads term %d without entry %+v, committed in term %d",
					st.ID, st.Term, ce.id, ce.in)
			}
		}
	}
	return nil
}

// onApply checks a command handed to a state machine.
func (c *checker) onApply(id raft.NodeID, e raft.Entry) error {
	first, ok := c.applied[e.Index]
	if !ok {
		c.applied[e.Index] = e.ID()
	} else if first != e.ID() {
		return fmt.Errorf("state machine safety: node %d applied %+v, but another node applied %+v", id, e.ID(), first)
	}
	return nil
}

// checkApplied verifies that a node has applied exactly the commands of its
// applied prefix, in order.
func checkApplied(st raft.Status, log []raft.Entry, got []raft.Index) error {
	n := 0
	for _, e := range log[:st.Applied] {
		if e.Type != raft.EntryCommand {
			continue
		}
		if n >= len(got) || got[n] != e.Index {
			return fmt.Errorf("node %d applied indexes %v, which skips or repeats a command near %d", st.ID, got, e.Index)
		}
		n++
	}
	if n != len(got) {
		return fmt.Errorf("node %d applied indexes %v, beyond its applied index %d", st.ID, got, st.Applied)
	}
	return nil
}
