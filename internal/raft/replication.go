package raft

import (
	"fmt"
	"slices"
)

// progress is the leader's view of one follower.
type progress struct {
	match Index // highest index known to be durable on the follower
	next  Index // next index to send

	// probing is set while the leader does not know where the logs agree. It
	// then keeps one position under test and moves next only on a response.
	// Otherwise it streams: next advances as soon as entries are sent, and a
	// lost message surfaces as a rejection of a later one.
	probing bool

	active bool // responded since the last checkQuorum

	// snapshot is the index of a snapshot that was sent and not acknowledged yet,
	// or 0. Until then the follower gets only heartbeats. waited counts them, so
	// that a lost snapshot is sent again.
	snapshot Index
	waited   int
}

// snapshotRetry is the number of heartbeats without an acknowledgement after which
// a snapshot is sent again. Snapshots are large, so this must not be hasty.
const snapshotRetry = 20

// appendAsLeader adds a new entry of the current term to the leader's log.
func (r *Raft) appendAsLeader(t EntryType, data []byte) EntryID {
	e := Entry{Index: r.log.lastIndex() + 1, Term: r.term, Type: t, Data: data}
	r.log.appendAt([]Entry{e})
	for _, p := range r.peers {
		if !r.progress[p].probing {
			r.sendAppend(p)
		}
	}
	return e.ID()
}

func (r *Raft) broadcastAppend() {
	for _, p := range r.peers {
		if pr := r.progress[p]; pr.snapshot != 0 {
			if pr.waited++; pr.waited >= snapshotRetry {
				pr.snapshot = 0
			}
		}
		r.sendAppend(p)
	}
}

// sendAppend sends the entries that follow next-1, up to the message limit. If
// there are none, the message is a heartbeat and still tests next-1.
func (r *Raft) sendAppend(to NodeID) {
	pr := r.progress[to]
	if pr.snapshot != 0 {
		// A heartbeat that claims nothing: every log agrees before its first entry.
		r.send(Message{Type: MsgAppend, To: to})
		return
	}
	prevTerm, ok := r.log.term(pr.next - 1)
	if !ok {
		// The entry was compacted, so the follower needs a snapshot.
		pr.snapshot, pr.waited, pr.probing = r.snapshot.ID.Index, 0, true
		snapshot := r.snapshot // the message must not change with the next Compact
		r.send(Message{Type: MsgSnapshot, To: to, Snapshot: &snapshot})
		return
	}
	hi := min(r.log.lastIndex(), pr.next-1+Index(r.maxEntries))
	entries := r.log.slice(pr.next, hi)
	r.send(Message{
		Type:    MsgAppend,
		To:      to,
		Prev:    EntryID{Index: pr.next - 1, Term: prevTerm},
		Entries: entries,
		Commit:  r.log.commit,
	})
	if !pr.probing {
		pr.next += Index(len(entries))
	}
}

// followSender accepts the sender of m as the leader of the current term.
func (r *Raft) followSender(m Message) {
	if r.role == Leader {
		panic(fmt.Sprintf("raft: safety violation: nodes %d and %d both lead term %d", r.id, m.From, r.term))
	}
	r.becomeFollower(r.term, m.From)
	r.electionElapsed = 0
}

// handleSnapshot replaces the log by a snapshot if the log lacks what it covers.
func (r *Raft) handleSnapshot(m Message) {
	r.followSender(m)
	id := m.Snapshot.ID
	if t, ok := r.log.term(id.Index); id.Index <= r.log.commit {
		// Late or repeated. Going back would undo commands that were applied.
		id.Index = r.log.commit
	} else if ok && t == id.Term {
		// The entries are here, only their commit was unknown. Entries after them
		// may have been acknowledged and must stay.
		r.log.commit = id.Index
	} else {
		r.log.restart(id)
		r.snapshot = *m.Snapshot
		r.installing = true
	}
	r.send(Message{Type: MsgAppendResponse, To: m.From, Match: id.Index})
}

func (r *Raft) handleAppend(m Message) {
	r.followSender(m)

	if m.Prev.Index < r.log.commit {
		if _, ok := r.log.term(m.Prev.Index); !ok {
			// Prev was compacted here. Everything up to commit matches any
			// current leader's log, so that much can be acknowledged.
			r.send(Message{Type: MsgAppendResponse, To: m.From, Prev: m.Prev, Match: r.log.commit})
			return
		}
	}

	// The consistency check. By induction, if Prev matches then so does
	// everything before it.
	if t, ok := r.log.term(m.Prev.Index); !ok || t != m.Prev.Term {
		r.send(Message{
			Type:     MsgAppendResponse,
			To:       m.From,
			Reject:   true,
			Prev:     m.Prev,
			Conflict: r.conflictHint(m.Prev.Index),
		})
		return
	}

	r.log.appendAt(m.Entries)

	// Only the prefix covered by this message is known to match the leader. Our
	// log may extend past it with entries the leader does not have, so neither
	// the acknowledgement nor the commit index may use lastIndex().
	match := m.Prev.Index + Index(len(m.Entries))
	r.log.commit = max(r.log.commit, min(m.Commit, match))
	r.send(Message{Type: MsgAppendResponse, To: m.From, Prev: m.Prev, Match: match})
}

// conflictHint tells the leader where to look next after a failed consistency
// check at index i: the term stored there and the first index of that term, or
// the end of the log with term zero if the log is too short.
func (r *Raft) conflictHint(i Index) EntryID {
	t, ok := r.log.term(i)
	if !ok {
		return EntryID{Index: r.log.lastIndex() + 1}
	}
	first, ok := r.log.firstIndexOfTerm(t)
	if !ok {
		first = i // i is the snapshot boundary itself
	}
	return EntryID{Index: first, Term: t}
}

func (r *Raft) handleAppendResponse(m Message) {
	if r.role != Leader {
		return
	}
	pr := r.progress[m.From]
	pr.active = true
	if pr.snapshot != 0 {
		// Only an acknowledgement from which the log can continue ends the wait.
		if m.Reject || m.Match < r.log.base.Index {
			return
		}
		pr.snapshot = 0
	}

	if m.Reject {
		// Ignore rejections that later responses have already superseded.
		if m.Prev.Index <= pr.match || (pr.probing && m.Prev.Index != pr.next-1) {
			return
		}
		// The bounds guarantee progress even if the hint is useless.
		pr.next = max(pr.match+1, min(m.Prev.Index, r.nextAfterConflict(m.Conflict)))
		pr.probing = true
		r.sendAppend(m.From)
		return
	}

	pr.match = max(pr.match, m.Match)
	if pr.probing {
		pr.probing = false
		pr.next = pr.match + 1
	}
	pr.next = max(pr.next, pr.match+1)
	r.maybeCommit()
	if pr.next <= r.log.lastIndex() {
		r.sendAppend(m.From)
	}
}

// nextAfterConflict picks the next index to try. If the leader also has entries
// of the follower's conflicting term, the logs may agree up to the end of the
// leader's run of that term. Otherwise the follower's whole run is wrong.
func (r *Raft) nextAfterConflict(c EntryID) Index {
	if c.Term != 0 {
		if last, ok := r.log.lastIndexOfTerm(c.Term); ok {
			return last + 1
		}
	}
	return c.Index
}

// maybeCommit advances the commit index to the highest entry that is durable on
// a quorum, provided that entry is from the current term.
//
// The term condition is the rule illustrated by Figure 8 of the Raft paper. An
// older entry stored on a majority can still be overwritten by a future leader.
// Once an entry of the current term is committed, every earlier entry is
// committed with it through the Log Matching property.
func (r *Raft) maybeCommit() {
	durable := []Index{r.log.stable}
	for _, p := range r.peers {
		durable = append(durable, r.progress[p].match)
	}
	slices.Sort(durable)
	n := durable[len(durable)-r.quorum()]
	if n <= r.log.commit {
		return
	}
	if t, ok := r.log.term(n); ok && t == r.term {
		r.log.commit = n
	}
}
