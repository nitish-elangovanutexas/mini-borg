package raft

import (
	"fmt"
	"slices"
	"testing"
)

// compact takes a snapshot on a node. Its data lists the commands that led to it.
func (c *cluster) compact(id NodeID, keep int) {
	c.t.Helper()
	st := c.nodes[id].Compact(fmt.Appendf(nil, "%q", c.commands(id)), keep)
	*c.disks[id] = st
}

func (c *cluster) countSnapshots() *int {
	n := new(int)
	drop := c.drop
	c.drop = func(m Message) bool {
		if m.Type == MsgSnapshot {
			*n++
		}
		return drop != nil && drop(m)
	}
	return n
}

// isolatedFollower returns a cluster in which node 3 missed the commands b to e.
func isolatedFollower(t *testing.T) *cluster {
	c := newCluster(t, 3)
	c.elect(1)
	c.propose(1, "a")
	c.tick(testHeartbeatTicks)
	c.isolate(3)
	for _, command := range []string{"b", "c", "d", "e"} {
		c.propose(1, command)
	}
	c.tick(testHeartbeatTicks)
	return c
}

func TestLaggingFollowerGetsSnapshot(t *testing.T) {
	c := isolatedFollower(t)
	c.compact(1, 0)
	c.propose(1, "f")
	c.heal()
	sent := c.countSnapshots()
	c.tick(3 * testHeartbeatTicks)
	c.propose(1, "g")
	c.tick(testHeartbeatTicks)
	c.requireApplied(3, "a", `["a" "b" "c" "d" "e"]`, "f", "g")
	if *sent != 1 {
		t.Errorf("%d snapshots were sent, want 1", *sent)
	}
	// The snapshot is durable: the node continues from it after a crash.
	c.crash(3)
	c.restart(3)
	if st := c.nodes[3].Status(); st.Base.Index != 6 || st.Applied != 6 || st.LastIndex != 8 {
		t.Errorf("after restart: %+v, want the snapshot at 6 and two entries", st)
	}
}

func TestSlightlyLaggingFollowerNeedsNoSnapshot(t *testing.T) {
	c := isolatedFollower(t)
	c.compact(1, 4)
	c.heal()
	sent := c.countSnapshots()
	c.tick(3 * testHeartbeatTicks)
	c.requireApplied(3, "a", "b", "c", "d", "e")
	if *sent != 0 {
		t.Errorf("%d snapshots were sent although the entries are still there", *sent)
	}
}

// Snapshots are large, so one in flight must not be repeated with every heartbeat,
// but a lost one must be. Meanwhile the follower must not start an election.
func TestLostSnapshotIsSentAgain(t *testing.T) {
	c := isolatedFollower(t)
	c.compact(1, 0)
	c.drop = func(m Message) bool { return m.Type == MsgSnapshot }
	sent := c.countSnapshots()
	c.tick(snapshotRetry * testHeartbeatTicks)
	if *sent != 1 {
		t.Fatalf("%d snapshots within the retry interval, want 1", *sent)
	}
	c.tick(3 * testHeartbeatTicks)
	if *sent != 2 {
		t.Fatalf("%d snapshots after the retry interval, want 2", *sent)
	}
	if st := c.nodes[1].Status(); st.Role != Leader || c.nodes[3].role != Follower {
		t.Errorf("the wait disturbed the cluster: node 1 is %v, node 3 is %v", st.Role, c.nodes[3].role)
	}
	c.drop = nil
	c.tick((snapshotRetry + 3) * testHeartbeatTicks)
	c.requireApplied(3, "a", `["a" "b" "c" "d" "e"]`)
}

func follower(t *testing.T, st PersistentState) *cluster {
	c := newClusterFrom(t, 64, []PersistentState{st, {}, {}})
	c.crash(2)
	c.crash(3)
	return c
}

func snapshotMessage(index Index, term Term) Message {
	return Message{Type: MsgSnapshot, From: 2, To: 1, Term: 9, Snapshot: &Snapshot{ID: EntryID{index, term}, Data: []byte("snapshot")}}
}

// step delivers a message and returns the only response.
func (c *cluster) step(m Message) Message {
	c.t.Helper()
	c.nodes[1].Step(m)
	c.flush(1)
	if len(c.queue) != 1 {
		c.t.Fatalf("responses = %+v, want one", c.queue)
	}
	defer func() { c.queue = nil }()
	return c.queue[0]
}

// Entries after the snapshot may already have been acknowledged to the leader.
func TestSnapshotKeepsMatchingSuffix(t *testing.T) {
	c := follower(t, state(9, 0, 1, 1, 2, 9))
	if got := c.step(snapshotMessage(3, 2)); got.Match != 3 || got.Reject {
		t.Errorf("response = %+v, want match 3", got)
	}
	c.requireTerms(1, 1, 1, 2, 9)
	if got := len(c.applied[1]); got != 3 {
		t.Errorf("%d entries applied, want the 3 that the snapshot proves committed", got)
	}
}

func TestSnapshotReplacesConflictingLog(t *testing.T) {
	c := follower(t, state(9, 0, 1, 1, 1, 1))
	if got := c.step(snapshotMessage(3, 2)); got.Match != 3 || got.Reject {
		t.Errorf("response = %+v, want match 3", got)
	}
	c.requireTerms(1)
	c.requireApplied(1, "snapshot")
	if disk := c.disks[1]; disk.Snapshot.ID != (EntryID{3, 2}) || len(disk.Entries) != 0 {
		t.Errorf("stored state = %+v", disk)
	}
}

func TestLateSnapshotDoesNotTurnBackTime(t *testing.T) {
	c := follower(t, state(9, 0, 1, 1, 2, 9))
	c.step(Message{Type: MsgAppend, From: 2, To: 1, Term: 9, Prev: EntryID{4, 9}, Commit: 4})
	if got := c.step(snapshotMessage(2, 1)); got.Match != 4 {
		t.Errorf("response = %+v, want match 4", got)
	}
	if got := len(c.applied[1]); got != 4 {
		t.Errorf("%d entries applied, want 4 and no snapshot", got)
	}
}

// A message must not change after it was handed out.
func TestSnapshotInFlightIsNotOverwritten(t *testing.T) {
	c := isolatedFollower(t)
	c.compact(1, 0)
	c.heal()
	var sent []*Snapshot
	c.drop = func(m Message) bool {
		if m.Type == MsgSnapshot {
			sent = append(sent, m.Snapshot)
		}
		return m.Type == MsgSnapshot
	}
	c.tick(2 * testHeartbeatTicks)
	c.propose(1, "f")
	c.compact(1, 0)
	if len(sent) != 1 || sent[0].ID.Index != 6 {
		t.Errorf("the snapshot in flight changed: %+v", sent[0].ID)
	}
}

func TestCompactKeepsRecentEntries(t *testing.T) {
	c := newCluster(t, 1)
	c.elect(1)
	for _, command := range []string{"a", "b", "c", "d"} {
		c.propose(1, command)
	}
	c.compact(1, 2)
	st := c.nodes[1].Status()
	if st.Snapshot.Index != 5 || st.Base.Index != 3 || len(c.nodes[1].Entries()) != 2 {
		t.Errorf("status = %+v with %d entries", st, len(c.nodes[1].Entries()))
	}
	c.propose(1, "e")
	c.compact(1, 100) // keeps what is there, and cannot bring back more
	if st := c.nodes[1].Status(); st.Snapshot.Index != 6 || st.Base.Index != 3 {
		t.Errorf("status = %+v", st)
	}
	c.restart(1)
	c.elect(1)
	c.propose(1, "f")
	if got := c.commands(1); !slices.Equal(got, []string{"f"}) {
		t.Errorf("applied after restart: %q", got)
	}
}
