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
}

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
		r.sendAppend(p)
	}
}

// sendAppend sends the entries that follow next-1, up to the message limit. If
// there are none, the message is a heartbeat and still tests next-1.
func (r *Raft) sendAppend(to NodeID) {
	pr := r.progress[to]
	prevTerm, ok := r.log.term(pr.next - 1)
	if !ok {
		// The entry was compacted, so the follower needs a snapshot. This cannot
		// happen until snapshots exist, because base stays at zero.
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

func (r *Raft) handleAppend(m Message) {
	if r.role == Leader {
		panic(fmt.Sprintf("raft: safety violation: nodes %d and %d both lead term %d", r.id, m.From, r.term))
	}
	r.becomeFollower(r.term, m.From)
	r.electionElapsed = 0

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
