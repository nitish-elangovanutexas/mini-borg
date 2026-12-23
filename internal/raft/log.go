package raft

import (
	"fmt"
	"slices"
	"sort"
)

// raftLog is the in-memory log plus the three watermarks that move over it.
//
// All positions are absolute Index values; only this file converts them to
// slice offsets. Compaction discards a prefix by advancing base, without touching
// election or replication code.
//
// Invariants:
//
//	entries[i].Index == base.Index + 1 + i
//	base.Index <= applied <= commit <= lastIndex()
//	stable <= lastIndex()
//
// Elements of entries are never overwritten in place (see appendAt), so slices
// handed out to messages and storage stay valid without copying.
type raftLog struct {
	base    EntryID
	entries []Entry

	stable  Index // entries up to here are durable on this node
	commit  Index // entries up to here are known to be committed
	applied Index // entries up to here were handed out for application
}

func newLog(base EntryID, entries []Entry) (raftLog, error) {
	prev := base
	for _, e := range entries {
		if e.Index != prev.Index+1 {
			return raftLog{}, fmt.Errorf("raft: log gap: index %d follows %d", e.Index, prev.Index)
		}
		if e.Term < prev.Term {
			return raftLog{}, fmt.Errorf("raft: term decreases from %d to %d at index %d", prev.Term, e.Term, e.Index)
		}
		prev = e.ID()
	}
	return raftLog{
		base:    base,
		entries: entries[:len(entries):len(entries)],
		stable:  prev.Index,
		commit:  base.Index,
		applied: base.Index,
	}, nil
}

func (l *raftLog) last() EntryID {
	if n := len(l.entries); n > 0 {
		return l.entries[n-1].ID()
	}
	return l.base
}

func (l *raftLog) lastIndex() Index { return l.last().Index }

// term returns the term of the entry at i. It reports false if the entry does
// not exist or has been compacted away.
func (l *raftLog) term(i Index) (Term, bool) {
	switch {
	case i == l.base.Index:
		return l.base.Term, true
	case i < l.base.Index || i > l.lastIndex():
		return 0, false
	default:
		return l.entries[i-l.base.Index-1].Term, true
	}
}

// slice returns the entries in [lo, hi]. The result has no spare capacity, so
// appending to it cannot write into the log.
func (l *raftLog) slice(lo, hi Index) []Entry {
	if lo > hi {
		return nil
	}
	if lo <= l.base.Index || hi > l.lastIndex() {
		panic(fmt.Sprintf("raft: slice [%d,%d] outside log (%d,%d]", lo, hi, l.base.Index, l.lastIndex()))
	}
	from, to := lo-l.base.Index-1, hi-l.base.Index
	return l.entries[from:to:to]
}

// appendAt makes the log contain ents, whose first index may lie anywhere up
// to lastIndex()+1. Entries already present are kept; the log is truncated only
// at a genuine conflict. Truncating unconditionally would let a delayed, shorter
// MsgAppend erase entries that were already acknowledged to the leader.
func (l *raftLog) appendAt(ents []Entry) {
	for i, e := range ents {
		if t, ok := l.term(e.Index); ok && t == e.Term {
			continue
		}
		l.truncateFrom(e.Index)
		l.entries = append(l.entries, ents[i:]...)
		return
	}
}

// truncateFrom removes every entry at or after i.
func (l *raftLog) truncateFrom(i Index) {
	if i > l.lastIndex() {
		if i != l.lastIndex()+1 {
			panic(fmt.Sprintf("raft: append at %d would leave a gap after %d", i, l.lastIndex()))
		}
		return
	}
	if i <= l.commit {
		panic(fmt.Sprintf("raft: safety violation: truncating committed entry %d (commit %d)", i, l.commit))
	}
	n := i - l.base.Index - 1
	// Capping the capacity forces the next append to reallocate, so slices that
	// still reference the removed entries are not overwritten.
	l.entries = l.entries[:n:n]
	l.stable = min(l.stable, i-1)
}

// compactTo forgets the entries up to i, which must have been applied. The rest is
// copied, because a slice of the old array would keep all of it in memory.
func (l *raftLog) compactTo(i Index) {
	if i > l.applied {
		panic(fmt.Sprintf("raft: compacting up to %d, but only %d entries were applied", i, l.applied))
	}
	t, _ := l.term(i)
	l.entries = slices.Clone(l.slice(i+1, l.lastIndex()))
	l.base = EntryID{Index: i, Term: t}
}

// restart empties the log so that it continues after a snapshot.
func (l *raftLog) restart(base EntryID) {
	*l = raftLog{base: base, stable: base.Index, commit: base.Index, applied: base.Index}
}

// firstIndexOfTerm returns the first index holding term t. Terms never decrease
// along a log, so binary search applies here and in lastIndexOfTerm.
func (l *raftLog) firstIndexOfTerm(t Term) (Index, bool) {
	n := sort.Search(len(l.entries), func(i int) bool { return l.entries[i].Term >= t })
	if n == len(l.entries) || l.entries[n].Term != t {
		return 0, false
	}
	return l.entries[n].Index, true
}

// lastIndexOfTerm returns the last index holding term t.
func (l *raftLog) lastIndexOfTerm(t Term) (Index, bool) {
	n := sort.Search(len(l.entries), func(i int) bool { return l.entries[i].Term > t })
	if n == 0 || l.entries[n-1].Term != t {
		return 0, false
	}
	return l.entries[n-1].Index, true
}

// upToDate reports whether a log ending in other is at least as up-to-date as
// this one (section 5.4.1 of the Raft paper).
func (l *raftLog) upToDate(other EntryID) bool {
	last := l.last()
	return other.Term > last.Term || (other.Term == last.Term && other.Index >= last.Index)
}
