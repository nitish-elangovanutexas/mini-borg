package raft

import (
	"math/rand/v2"
	"slices"
	"testing"
)

const (
	testElectionTicks  = 10
	testHeartbeatTicks = 2
)

// cluster wires cores together with a lossless in-order network. Targeted tests
// use it to script exact scenarios; randomized faults belong in internal/sim.
type cluster struct {
	t          *testing.T
	ids        []NodeID
	maxEntries int
	nodes      map[NodeID]*Raft // absent while crashed
	disks      map[NodeID]*PersistentState
	applied    map[NodeID][]Entry
	queue      []Message
	// drop, if set, discards messages for which it returns true.
	drop func(Message) bool
}

func newCluster(t *testing.T, n int) *cluster {
	states := make([]PersistentState, n)
	return newClusterFrom(t, 64, states)
}

// newClusterFrom starts node i+1 from states[i].
func newClusterFrom(t *testing.T, maxEntries int, states []PersistentState) *cluster {
	c := &cluster{
		t:          t,
		maxEntries: maxEntries,
		nodes:      map[NodeID]*Raft{},
		disks:      map[NodeID]*PersistentState{},
		applied:    map[NodeID][]Entry{},
	}
	for i := range states {
		c.ids = append(c.ids, NodeID(i+1))
		c.disks[NodeID(i+1)] = &states[i]
	}
	for _, id := range c.ids {
		c.restart(id)
	}
	return c
}

func (c *cluster) restart(id NodeID) {
	c.t.Helper()
	disk := c.disks[id]
	r, err := New(Config{
		ID:                   id,
		Peers:                c.ids,
		ElectionTicks:        testElectionTicks,
		HeartbeatTicks:       testHeartbeatTicks,
		MaxEntriesPerMessage: c.maxEntries,
		Rand:                 rand.New(rand.NewPCG(uint64(id), 0)),
	}, PersistentState{HardState: disk.HardState, Snapshot: disk.Snapshot, Entries: slices.Clone(disk.Entries)})
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = r
	c.applied[id] = nil
}

func (c *cluster) crash(id NodeID) { delete(c.nodes, id) }

// flush handles every pending Ready of a node in the order the contract requires.
func (c *cluster) flush(id NodeID) {
	r := c.nodes[id]
	disk := c.disks[id]
	for {
		rd, ok := r.Ready()
		if !ok {
			return
		}
		if rd.HardState != nil {
			disk.HardState = *rd.HardState
		}
		if rd.Snapshot != nil {
			disk.Snapshot, disk.Entries = *rd.Snapshot, nil
			c.applied[id] = append(c.applied[id], Entry{Data: rd.Snapshot.Data})
		}
		if len(rd.Entries) > 0 {
			keep := rd.Entries[0].Index - disk.Snapshot.ID.Index - 1
			disk.Entries = append(slices.Clone(disk.Entries[:keep]), rd.Entries...)
		}
		c.queue = append(c.queue, rd.Messages...)
		c.applied[id] = append(c.applied[id], rd.Committed...)
		r.Advance(rd)
	}
}

// settle delivers messages until none are left. No time passes.
func (c *cluster) settle() {
	c.t.Helper()
	for range 10000 {
		for _, id := range c.ids {
			if c.nodes[id] != nil {
				c.flush(id)
			}
		}
		if len(c.queue) == 0 {
			return
		}
		m := c.queue[0]
		c.queue = c.queue[1:]
		if c.nodes[m.To] == nil || (c.drop != nil && c.drop(m)) {
			continue
		}
		c.nodes[m.To].Step(m)
	}
	c.t.Fatal("cluster did not settle")
}

// tick advances every live node by one tick, n times, settling in between.
func (c *cluster) tick(n int) {
	c.t.Helper()
	for range n {
		for _, id := range c.ids {
			if c.nodes[id] != nil {
				c.nodes[id].Tick()
			}
		}
		c.settle()
	}
}

// elect makes id time out now, once the other nodes no longer hear a leader. It
// tries twice, because the first attempt may only teach id the current term.
func (c *cluster) elect(id NodeID) {
	c.t.Helper()
	r := c.nodes[id]
	for attempt := 0; attempt < 2 && r.role != Leader; attempt++ {
		for _, other := range c.nodes {
			if other.role != Leader {
				other.electionElapsed = other.electionTicks
			}
		}
		r.electionElapsed = r.electionTimeout
		r.Tick()
		c.settle()
	}
	if r.role != Leader {
		c.t.Fatalf("node %d is %v after its campaign, want leader", id, r.role)
	}
}

func (c *cluster) propose(id NodeID, data string) EntryID {
	c.t.Helper()
	e, err := c.nodes[id].Propose([]byte(data))
	if err != nil {
		c.t.Fatalf("propose on %d: %v", id, err)
	}
	c.settle()
	return e
}

// isolate cuts the given nodes off from the rest. Links among them stay up.
func (c *cluster) isolate(ids ...NodeID) {
	c.drop = func(m Message) bool {
		return slices.Contains(ids, m.From) != slices.Contains(ids, m.To)
	}
}

func (c *cluster) heal() { c.drop = nil }

// commands returns the client commands a node has applied.
func (c *cluster) commands(id NodeID) []string {
	var out []string
	for _, e := range c.applied[id] {
		if e.Type == EntryCommand {
			out = append(out, string(e.Data))
		}
	}
	return out
}

func (c *cluster) requireApplied(id NodeID, want ...string) {
	c.t.Helper()
	if got := c.commands(id); !slices.Equal(got, want) {
		c.t.Fatalf("node %d applied %q, want %q", id, got, want)
	}
}

func (c *cluster) requireTerms(id NodeID, want ...Term) {
	c.t.Helper()
	if got := termsOf(c.nodes[id].Entries()); !slices.Equal(got, want) {
		c.t.Fatalf("node %d log terms = %v, want %v", id, got, want)
	}
}

func state(term Term, vote NodeID, logTerms ...Term) PersistentState {
	return PersistentState{
		HardState: HardState{Term: term, Vote: vote},
		Entries:   entriesWithTerms(1, logTerms...),
	}
}
