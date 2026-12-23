package raft

// resetElectionTimer restarts the timer with a fresh random timeout, so that
// split votes are unlikely to repeat.
func (r *Raft) resetElectionTimer() {
	r.electionElapsed = 0
	r.electionTimeout = r.electionTicks + r.rng.IntN(r.electionTicks)
}

// becomeFollower moves to the given term, which must not be older than the
// current one, and follows leader (None if unknown).
func (r *Raft) becomeFollower(term Term, leader NodeID) {
	if term > r.term {
		r.term = term
		r.vote = None
	}
	// A follower that merely learns of a newer term keeps its running timer.
	// Only contact with a leader or a granted vote may postpone its election.
	if r.role != Follower {
		r.resetElectionTimer()
	}
	r.role = Follower
	r.leader = leader
	r.votes = nil
	r.progress = nil
}

// startPreVote begins a campaign by asking whether an election could be won.
// It changes no durable state, so a node cut off from the majority keeps its
// term and does not depose a healthy leader when it returns.
func (r *Raft) startPreVote() {
	r.role = PreCandidate
	r.campaign(MsgPreVote)
}

// startElection begins a real election in a new term.
func (r *Raft) startElection() {
	r.role = Candidate
	r.term++
	r.vote = r.id
	r.campaign(MsgVote)
}

func (r *Raft) campaign(request MessageType) {
	r.leader = None
	r.votes = map[NodeID]bool{}
	r.resetElectionTimer()
	for _, p := range r.peers {
		r.send(Message{Type: request, To: p, Prev: r.log.last()})
	}
	r.recordGrant(r.id)
}

// recordGrant counts a vote and moves the campaign on once it has a quorum.
func (r *Raft) recordGrant(from NodeID) {
	r.votes[from] = true
	if len(r.votes) < r.quorum() {
		return
	}
	if r.role == PreCandidate {
		r.startElection()
	} else {
		r.becomeLeader()
	}
}

func (r *Raft) handlePreVote(m Message) {
	// Refuse while a leader is alive. Otherwise a node that lost only its own
	// link to the leader could still force an election.
	leaderAlive := r.role == Leader || (r.leader != None && r.electionElapsed < r.electionTicks)
	granted := !leaderAlive && r.log.upToDate(m.Prev)
	r.send(Message{Type: MsgPreVoteResponse, To: m.From, Reject: !granted})
}

func (r *Raft) handlePreVoteResponse(m Message) {
	if r.role == PreCandidate && !m.Reject {
		r.recordGrant(m.From)
	}
}

func (r *Raft) handleVote(m Message) {
	// One vote per term. A repeated request from the same candidate is granted
	// again, because the first response may have been lost.
	canVote := r.vote == None || r.vote == m.From
	granted := canVote && r.log.upToDate(m.Prev)
	if granted {
		r.becomeFollower(r.term, None) // abandons a pre-vote in progress
		r.vote = m.From
		r.resetElectionTimer()
	}
	r.send(Message{Type: MsgVoteResponse, To: m.From, Reject: !granted})
}

func (r *Raft) handleVoteResponse(m Message) {
	if r.role == Candidate && !m.Reject {
		r.recordGrant(m.From)
	}
}

func (r *Raft) becomeLeader() {
	r.role = Leader
	r.leader = r.id
	r.votes = nil
	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.progress = make(map[NodeID]*progress, len(r.peers))
	for _, p := range r.peers {
		r.progress[p] = &progress{next: r.log.lastIndex() + 1, probing: true}
	}
	// Entries from earlier terms cannot be committed by counting replicas (see
	// maybeCommit). A no-op of this term commits them all without waiting for
	// a client.
	r.appendAsLeader(EntryNoop, nil)
	r.broadcastAppend()
}

func (r *Raft) tickLeader() {
	r.heartbeatElapsed++
	if r.heartbeatElapsed >= r.heartbeatTicks {
		r.heartbeatElapsed = 0
		r.broadcastAppend()
	}
	if r.electionElapsed >= r.electionTicks {
		r.electionElapsed = 0
		r.checkQuorum()
	}
}

// checkQuorum steps down if a quorum has not responded for a full election
// timeout. Without it, a leader that can send but not receive would suppress
// elections forever: its heartbeats keep followers loyal while nothing commits.
func (r *Raft) checkQuorum() {
	active := 1
	for _, p := range r.peers {
		if r.progress[p].active {
			active++
		}
		r.progress[p].active = false
	}
	if active < r.quorum() {
		r.becomeFollower(r.term, None)
	}
}
