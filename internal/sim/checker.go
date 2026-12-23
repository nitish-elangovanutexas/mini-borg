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
	// applied and snapshots hold what the first node got at an index. All others
	// must get the same.
	applied   map[raft.Index]appliedEntry
	snapshots map[raft.Index]string
}

type appliedEntry struct {
	id  raft.EntryID
	out any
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
		leaders:   map[raft.Term]raft.NodeID{},
		entries:   map[raft.EntryID]entryFacts{},
		applied:   map[raft.Index]appliedEntry{},
		snapshots: map[raft.Index]string{},
	}
}

// observe checks one node's state after an event. The log starts after st.Base.
// What came before it was replaced by a snapshot, and must have been committed.
func (c *checker) observe(st raft.Status, log []raft.Entry) error {
	base := st.Base
	if base.Index > 0 {
		if int(base.Index) > len(c.committed) || c.committed[base.Index-1].id != base {
			return fmt.Errorf("node %d replaced entries up to %+v by a snapshot, but they were not committed", st.ID, base)
		}
	}
	if base.Index > st.Snapshot.Index {
		return fmt.Errorf("node %d forgot entries up to %d, but its snapshot covers only %d", st.ID, base.Index, st.Snapshot.Index)
	}
	if st.Role == raft.Leader {
		if other, ok := c.leaders[st.Term]; ok && other != st.ID {
			return fmt.Errorf("election safety: nodes %d and %d both led term %d", other, st.ID, st.Term)
		}
		c.leaders[st.Term] = st.ID
	}

	// Log matching says that an (index, term) pair identifies the entry and all
	// entries before it. That holds for all logs if every pair ever seen always
	// has the same content and the same predecessor.
	prev := base.Term
	for i, e := range log {
		if want := base.Index + raft.Index(i+1); e.Index != want {
			return fmt.Errorf("node %d stores index %d in the place of %d", st.ID, e.Index, want)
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

	if last := base.Index + raft.Index(len(log)); st.Commit < base.Index || st.Commit > last {
		return fmt.Errorf("node %d committed up to %d with a log from %d to %d", st.ID, st.Commit, base.Index, last)
	}
	for _, e := range log[:st.Commit-base.Index] {
		i := int(e.Index) - 1
		if i == len(c.committed) {
			c.committed = append(c.committed, committedEntry{id: e.ID(), in: st.Term})
		} else if c.committed[i].id != e.ID() {
			return fmt.Errorf("state machine safety: node %d committed %+v, but %+v was committed before",
				st.ID, e.ID(), c.committed[i].id)
		}
	}

	if st.Role == raft.Leader {
		for i, ce := range c.committed[min(int(base.Index), len(c.committed)):] {
			if ce.in < st.Term && (i >= len(log) || log[i].ID() != ce.id) {
				return fmt.Errorf("leader completeness: node %d leads term %d without entry %+v, committed in term %d",
					st.ID, st.Term, ce.id, ce.in)
			}
		}
	}
	return nil
}

// logView is what decides over a node's votes: the entries after base.
type logView struct {
	node    raft.NodeID
	base    raft.EntryID
	entries []raft.Entry
}

func (l logView) last() raft.EntryID {
	if n := len(l.entries); n > 0 {
		return l.entries[n-1].ID()
	}
	return l.base
}

// contains reports whether the log has a committed entry. Everything up to base
// was committed as well, so nothing else can have been in its place.
func (l logView) contains(id raft.EntryID) bool {
	if id.Index <= l.base.Index {
		return true
	}
	i := int(id.Index - l.base.Index - 1)
	return i < len(l.entries) && l.entries[i].ID() == id
}

// commitIsFinal checks that the latest committed entry cannot be lost: no node
// without it has a log that a quorum would vote for.
//
// This follows from leader completeness, but does not wait for an election that goes
// wrong. A commit that breaks the rule of Figure 8 is reported at once, although in
// most runs nothing bad would come of it.
func (c *checker) commitIsFinal(logs []logView) error {
	newest := c.committed[len(c.committed)-1].id
	for _, candidate := range logs {
		if candidate.contains(newest) {
			continue
		}
		votes, mine := 0, candidate.last()
		for _, voter := range logs {
			if last := voter.last(); mine.Term > last.Term || (mine.Term == last.Term && mine.Index >= last.Index) {
				votes++
			}
		}
		if votes > len(logs)/2 {
			return fmt.Errorf("commit safety: entry %+v is committed, but node %d could win an election without it", newest, candidate.node)
		}
	}
	return nil
}

// onApply checks a command that a node applied after everything up to before.
func (c *checker) onApply(id raft.NodeID, before raft.Index, e raft.Entry, out any) error {
	if e.Index <= before {
		return fmt.Errorf("node %d applied index %d again", id, e.Index)
	}
	if err := c.allApplied(id, before, e.Index-1); err != nil {
		return err
	}
	first, ok := c.applied[e.Index]
	if !ok {
		c.applied[e.Index] = appliedEntry{e.ID(), out}
		return nil
	}
	if first.id != e.ID() {
		return fmt.Errorf("state machine safety: node %d applied %+v, but another node applied %+v", id, e.ID(), first.id)
	}
	// Equal commands must have equal effects, also after a restart from a snapshot.
	if first.out != out {
		return fmt.Errorf("node %d answered %+v with %+v, but another node with %+v", id, e.ID(), out, first.out)
	}
	return nil
}

// allApplied checks that a node whose state machine contains everything up to have
// did not skip a command up to want.
func (c *checker) allApplied(id raft.NodeID, have, want raft.Index) error {
	for i := have + 1; i <= want; i++ {
		if e := c.committed[i-1].id; c.entries[e].typ == raft.EntryCommand {
			return fmt.Errorf("node %d skipped the command %+v", id, e)
		}
	}
	return nil
}

// onSnapshot checks a snapshot that a node took at an index.
func (c *checker) onSnapshot(id raft.NodeID, at raft.Index, data []byte) error {
	if first, ok := c.snapshots[at]; ok && first != string(data) {
		return fmt.Errorf("nodes disagree on the state at %d: node %d has\n%s\nanother node has\n%s", at, id, data, first)
	}
	c.snapshots[at] = string(data)
	return nil
}

// onRestore checks a snapshot that replaces the state of a node.
func (c *checker) onRestore(id raft.NodeID, before, at raft.Index, data []byte) error {
	if at <= before {
		return fmt.Errorf("node %d goes back from %d to a snapshot at %d", id, before, at)
	}
	if taken, ok := c.snapshots[at]; !ok || taken != string(data) {
		return fmt.Errorf("node %d loads a snapshot at %d that no node took", id, at)
	}
	return nil
}
