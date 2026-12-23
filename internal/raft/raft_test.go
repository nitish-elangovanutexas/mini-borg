package raft

import (
	"fmt"
	"slices"
	"testing"
)

func TestElectsLeaderAndReplicates(t *testing.T) {
	for _, n := range []int{1, 3, 5} {
		t.Run(fmt.Sprintf("%d nodes", n), func(t *testing.T) {
			c := newCluster(t, n)
			c.tick(4 * testElectionTicks)
			var leaders []NodeID
			for _, id := range c.ids {
				if c.nodes[id].role == Leader {
					leaders = append(leaders, id)
				}
			}
			if len(leaders) != 1 {
				t.Fatalf("leaders = %v, want exactly one", leaders)
			}
			c.propose(leaders[0], "a")
			c.propose(leaders[0], "b")
			c.tick(testHeartbeatTicks) // carries the commit index to followers
			for _, id := range c.ids {
				c.requireApplied(id, "a", "b")
			}
		})
	}
}

func TestProposeOnFollower(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	if _, err := c.nodes[2].Propose([]byte("x")); err != ErrNotLeader {
		t.Errorf("err = %v, want ErrNotLeader", err)
	}
}

// TestFigure8 replays Figure 8 of the Raft paper from state (c): S1 leads term
// 4 and has just copied an entry of term 2 to a majority, while S5 holds a
// conflicting entry of term 3. Unlike in the paper, S2 receives the old entry
// only now, together with S3, so that S1 sees both acknowledge it.
func TestFigure8(t *testing.T) {
	setup := func(t *testing.T) *cluster {
		c := newClusterFrom(t, 1 /* so old entries travel without the no-op */, []PersistentState{
			state(3, 0, 1, 2),
			state(3, 5, 1),
			state(3, 5, 1),
			state(3, 5, 1),
			state(3, 5, 1, 3),
		})
		// S4 and S5 are unreachable, and the no-op of term 4 is lost whenever the
		// receiver could store it. S2 and S3 each see it once: they still miss
		// entry 2, so they reject it, which is how S1 learns to send entry 2.
		c.drop = func(m Message) bool {
			storesNoop := len(m.Entries) > 0 && m.Entries[0].Term == 4 && len(c.nodes[m.To].Entries()) == 2
			return m.From >= 4 || m.To >= 4 || storesNoop
		}
		c.elect(1)
		c.requireTerms(1, 1, 2, 4)
		for _, id := range []NodeID{2, 3} {
			c.requireTerms(id, 1, 2)
			// Without this the test could pass because S1 never saw a majority.
			if got := c.nodes[1].progress[id].match; got != 2 {
				t.Fatalf("precondition: S1 knows S%d matches up to %d, want 2", id, got)
			}
		}
		return c
	}

	t.Run("old entry on a majority is not committed and may be overwritten", func(t *testing.T) {
		c := setup(t)
		if got := c.nodes[1].log.commit; got != 0 {
			t.Fatalf("S1 committed up to %d by counting replicas of an old term", got)
		}
		// (d): S1 crashes, and S5 wins with the votes of S3 and S4.
		c.crash(1)
		c.drop = func(m Message) bool { return m.From == 2 || m.To == 2 }
		c.elect(5)
		c.requireTerms(3, 1, 3, 5)

		c.heal()
		c.restart(1)
		c.tick(2 * testHeartbeatTicks)
		for _, id := range c.ids {
			c.requireTerms(id, 1, 3, 5)
			if got := c.nodes[id].log.commit; got != 3 {
				t.Errorf("node %d commit = %d, want 3", id, got)
			}
		}
	})

	t.Run("committing an entry of the current term commits the old one", func(t *testing.T) {
		// (e): the term 4 entry reaches a majority before S1 crashes.
		c := setup(t)
		c.drop = func(m Message) bool { return m.From >= 4 || m.To >= 4 }
		c.tick(testHeartbeatTicks)
		if got := c.nodes[1].log.commit; got != 3 {
			t.Fatalf("S1 commit = %d, want 3", got)
		}
		// S5 can no longer win: S2 and S3 have more up-to-date logs.
		c.crash(1)
		c.heal()
		c.nodes[5].electionElapsed = c.nodes[5].electionTimeout
		c.nodes[5].Tick()
		c.settle()
		if c.nodes[5].role == Leader {
			t.Fatal("S5 was elected without a committed entry")
		}
	})
}

// A leader cut off with a minority must not commit, must step down, and must
// discard its uncommitted entries when it returns.
func TestStaleLeader(t *testing.T) {
	c := newCluster(t, 5)
	c.elect(1)
	c.propose(1, "before")

	c.isolate(1, 2)
	c.propose(1, "lost")
	c.requireApplied(1, "before")

	c.elect(3)
	c.propose(3, "after")
	c.requireApplied(3, "before", "after")
	if c.nodes[1].role != Leader || c.nodes[1].term >= c.nodes[3].term {
		t.Fatalf("precondition: node 1 should still lead an older term, is %+v", c.nodes[1].Status())
	}

	c.heal()
	c.tick(2 * testHeartbeatTicks)
	for _, id := range c.ids {
		c.requireApplied(id, "before", "after")
	}
	if st := c.nodes[1].Status(); st.Role != Follower || st.Leader != 3 {
		t.Errorf("old leader is %v following %d, want follower of 3", st.Role, st.Leader)
	}
}

func TestCheckQuorumDeposesIsolatedLeader(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	term := c.nodes[1].term
	c.isolate(1)
	c.tick(2 * testElectionTicks)
	if st := c.nodes[1].Status(); st.Role == Leader || st.Term != term {
		t.Errorf("isolated leader is %v in term %d, want non-leader in term %d", st.Role, st.Term, term)
	}
}

// The leader can send but not receive. Its heartbeats keep pre-votes from being
// granted, so only check-quorum lets the cluster recover.
func TestOneWayPartitionRecovers(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	c.drop = func(m Message) bool { return m.To == 1 }
	c.tick(6 * testElectionTicks)
	if c.nodes[2].role != Leader && c.nodes[3].role != Leader {
		t.Fatalf("no new leader: 2 is %v, 3 is %v", c.nodes[2].role, c.nodes[3].role)
	}
}

// TestDivergentLogs starts from Figure 7 of the Raft paper, which shows every
// way a follower's log can differ from a new leader's.
func TestDivergentLogs(t *testing.T) {
	for _, maxEntries := range []int{1, 3, 64} {
		t.Run(fmt.Sprintf("batch %d", maxEntries), func(t *testing.T) {
			leader := []Term{1, 1, 1, 4, 4, 5, 5, 6, 6, 6}
			c := newClusterFrom(t, maxEntries, []PersistentState{
				state(7, 0, leader...),
				state(6, 0, 1, 1, 1, 4, 4, 5, 5, 6, 6),          // (a)
				state(4, 0, 1, 1, 1, 4),                         // (b)
				state(6, 0, 1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 6),    // (c)
				state(7, 0, 1, 1, 1, 4, 4, 5, 5, 6, 6, 6, 7, 7), // (d)
				state(4, 0, 1, 1, 1, 4, 4, 4, 4),                // (e)
				state(3, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3, 3, 3),    // (f)
			})
			c.elect(1)
			c.tick(2 * testHeartbeatTicks)
			want := append(slices.Clone(leader), 8)
			for _, id := range c.ids {
				c.requireTerms(id, want...)
				if got := c.nodes[id].log.commit; got != 11 {
					t.Errorf("node %d commit = %d, want 11", id, got)
				}
			}
		})
	}
}

// Backtracking must cost one round trip per conflicting term, not per entry.
func TestFastBacktracking(t *testing.T) {
	leaderLog := slices.Concat(slices.Repeat([]Term{1}, 10), slices.Repeat([]Term{5}, 200))
	followerLog := slices.Concat(
		slices.Repeat([]Term{1}, 10), slices.Repeat([]Term{2}, 100), slices.Repeat([]Term{3}, 100))
	c := newClusterFrom(t, 1000, []PersistentState{
		state(5, 0, leaderLog...), state(5, 0, leaderLog...), state(4, 0, followerLog...),
	})
	appends := 0
	c.drop = func(m Message) bool {
		if m.Type == MsgAppend && m.To == 3 {
			appends++
		}
		return false
	}
	c.elect(1)
	c.requireTerms(3, append(slices.Clone(leaderLog), 6)...)
	// Rejected at the end of the log, rejected at the end of term 2, accepted.
	if appends != 3 {
		t.Errorf("took %d appends to repair two conflicting terms, want 3", appends)
	}
}

// Pre-vote: a node that was cut off returns without disturbing the leader.
func TestRejoinAfterPartition(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	term := c.nodes[1].term

	c.isolate(3)
	c.tick(20 * testElectionTicks)
	c.propose(1, "while away")
	if got := c.nodes[3].term; got != term {
		t.Errorf("isolated node moved to term %d, want %d", got, term)
	}

	c.heal()
	c.tick(2 * testElectionTicks)
	if st := c.nodes[1].Status(); st.Role != Leader || st.Term != term {
		t.Errorf("leader was disturbed: %v in term %d, want leader in term %d", st.Role, st.Term, term)
	}
	c.requireApplied(3, "while away")
}

func TestPreVoteRefusedWhileLeaderAlive(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	c.tick(1)
	r := c.nodes[2]
	r.Step(Message{Type: MsgPreVote, From: 3, To: 2, Term: r.term, Prev: r.log.last()})
	rd, _ := r.Ready()
	if len(rd.Messages) != 1 || !rd.Messages[0].Reject {
		t.Errorf("got %+v, want a rejected pre-vote", rd.Messages)
	}
}

func vote(t *testing.T, r *Raft, from NodeID, term Term, last EntryID) (granted bool, rd Ready) {
	t.Helper()
	r.Step(Message{Type: MsgVote, From: from, To: r.id, Term: term, Prev: last})
	rd, _ = r.Ready()
	r.Advance(rd)
	if len(rd.Messages) != 1 || rd.Messages[0].Type != MsgVoteResponse {
		t.Fatalf("got %+v, want one vote response", rd.Messages)
	}
	return !rd.Messages[0].Reject, rd
}

func TestVoteOncePerTermAcrossRestart(t *testing.T) {
	c := newCluster(t, 3)
	granted, rd := vote(t, c.nodes[1], 2, 5, EntryID{})
	if !granted {
		t.Fatal("first vote refused")
	}
	if rd.HardState == nil || *rd.HardState != (HardState{Term: 5, Vote: 2}) {
		t.Fatalf("vote sent without persisting it: %+v", rd.HardState)
	}
	c.disks[1].HardState = *rd.HardState
	for _, restarted := range []bool{false, true} {
		if restarted {
			c.restart(1)
		}
		if granted, _ := vote(t, c.nodes[1], 3, 5, EntryID{}); granted {
			t.Errorf("restarted=%v: voted for a second candidate in the same term", restarted)
		}
		if granted, _ := vote(t, c.nodes[1], 2, 5, EntryID{}); !granted {
			t.Errorf("restarted=%v: repeated request from the same candidate refused", restarted)
		}
	}
}

func TestVoteRequiresUpToDateLog(t *testing.T) {
	tests := []struct {
		last EntryID
		want bool
	}{
		{EntryID{Index: 3, Term: 2}, true},
		{EntryID{Index: 4, Term: 2}, true},
		{EntryID{Index: 1, Term: 3}, true},
		{EntryID{Index: 2, Term: 2}, false},
		{EntryID{Index: 9, Term: 1}, false},
	}
	for _, tc := range tests {
		c := newClusterFrom(t, 64, []PersistentState{state(2, 0, 1, 2, 2), {}, {}})
		if got, _ := vote(t, c.nodes[1], 2, 7, tc.last); got != tc.want {
			t.Errorf("candidate ending in %+v: granted = %v, want %v", tc.last, got, tc.want)
		}
	}
}

func stepAppend(t *testing.T, r *Raft, m Message) Message {
	t.Helper()
	m.Type, m.From, m.To, m.Term = MsgAppend, 2, r.id, r.term
	r.Step(m)
	rd, _ := r.Ready()
	r.Advance(rd)
	if len(rd.Messages) != 1 {
		t.Fatalf("got %d messages, want 1", len(rd.Messages))
	}
	return rd.Messages[0]
}

// A delayed append that covers less than the follower already has must not
// shorten the log: those entries may have been acknowledged and committed.
func TestDelayedAppendDoesNotTruncate(t *testing.T) {
	c := newClusterFrom(t, 64, []PersistentState{state(1, 0, 1, 1, 1), {}, {}})
	resp := stepAppend(t, c.nodes[1], Message{Prev: EntryID{}, Entries: entriesWithTerms(1, 1)})
	c.requireTerms(1, 1, 1, 1)
	if resp.Reject || resp.Match != 1 {
		t.Errorf("response = %+v, want success with match 1", resp)
	}
}

// The leader's commit index may be ahead of what this message proves to match.
func TestFollowerCommitsOnlyMatchedPrefix(t *testing.T) {
	c := newClusterFrom(t, 64, []PersistentState{state(3, 0, 1, 1, 2), {}, {}})
	stepAppend(t, c.nodes[1], Message{Prev: EntryID{Index: 1, Term: 1}, Commit: 3})
	if got := c.nodes[1].log.commit; got != 1 {
		t.Errorf("commit = %d, want 1: entries 2 and 3 were not checked against the leader", got)
	}
}

// Losing messages while streaming must not stall replication for longer than a
// heartbeat, and stale rejections must not move the leader backwards.
func TestLostAppendIsRepaired(t *testing.T) {
	c := newCluster(t, 3)
	c.elect(1)
	c.propose(1, "a")
	c.drop = func(m Message) bool { return m.Type == MsgAppend && m.To != 1 }
	for i := range 5 {
		c.propose(1, fmt.Sprint(i))
	}
	c.requireApplied(1, "a")
	c.heal()
	c.tick(2 * testHeartbeatTicks)
	for _, id := range c.ids {
		c.requireApplied(id, "a", "0", "1", "2", "3", "4")
	}
}

// The leader's own copy counts towards the quorum only once it is durable.
func TestLeaderCountsItselfOnlyWhenDurable(t *testing.T) {
	c := newCluster(t, 1)
	c.elect(1)
	r := c.nodes[1]
	if _, err := r.Propose([]byte("x")); err != nil {
		t.Fatal(err)
	}
	rd, _ := r.Ready()
	if len(rd.Entries) != 1 || len(rd.Committed) != 0 {
		t.Fatalf("first Ready persists %d and commits %d entries, want 1 and 0", len(rd.Entries), len(rd.Committed))
	}
	r.Advance(rd)
	rd, _ = r.Ready()
	if len(rd.Committed) != 1 {
		t.Fatalf("second Ready commits %d entries, want 1", len(rd.Committed))
	}
}

// The core must already work on a log whose prefix was compacted.
func TestReplicationWithCompactedPrefix(t *testing.T) {
	base := EntryID{Index: 50, Term: 3}
	compacted := func(terms ...Term) PersistentState {
		return PersistentState{HardState: HardState{Term: 4}, Snapshot: Snapshot{ID: base}, Entries: entriesWithTerms(51, terms...)}
	}
	c := newClusterFrom(t, 64, []PersistentState{compacted(3, 4), compacted(3, 3, 3), compacted()})
	c.elect(1)
	c.propose(1, "x")
	c.tick(testHeartbeatTicks)
	for _, id := range c.ids {
		c.requireTerms(id, 3, 4, 5, 5)
		c.requireApplied(id, "", "", "x")
	}
}

func TestInputBetweenReadyAndAdvancePanics(t *testing.T) {
	c := newCluster(t, 1)
	c.elect(1)
	r := c.nodes[1]
	if _, err := r.Propose(nil); err != nil {
		t.Fatal(err)
	}
	if _, ok := r.Ready(); !ok {
		t.Fatal("no Ready")
	}
	defer func() {
		if recover() == nil {
			t.Error("Tick before Advance did not panic")
		}
	}()
	r.Tick()
}

func TestConfigValidation(t *testing.T) {
	valid := newCluster(t, 3)
	cfg := Config{ID: 1, Peers: valid.ids, ElectionTicks: 10, HeartbeatTicks: 1, MaxEntriesPerMessage: 1, Rand: valid.nodes[1].rng}
	if _, err := New(cfg, PersistentState{}); err != nil {
		t.Fatalf("valid config refused: %v", err)
	}
	for name, mutate := range map[string]func(*Config){
		"zero ID":           func(c *Config) { c.ID = 0 },
		"not a member":      func(c *Config) { c.ID = 9 },
		"duplicate peers":   func(c *Config) { c.Peers = []NodeID{1, 2, 2} },
		"zero peer":         func(c *Config) { c.Peers = []NodeID{1, 0} },
		"slow heartbeat":    func(c *Config) { c.HeartbeatTicks = 10 },
		"no heartbeat":      func(c *Config) { c.HeartbeatTicks = 0 },
		"empty batches":     func(c *Config) { c.MaxEntriesPerMessage = 0 },
		"missing generator": func(c *Config) { c.Rand = nil },
	} {
		bad := cfg
		mutate(&bad)
		if _, err := New(bad, PersistentState{}); err == nil {
			t.Errorf("%s: no error", name)
		}
	}
	if _, err := New(cfg, state(1, 0, 2)); err == nil {
		t.Error("log ahead of the stored term: no error")
	}
}
