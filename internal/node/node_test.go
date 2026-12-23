package node

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// journal records the order of side effects across storage, transport and
// state machine.
type journal struct {
	events  []string
	saveErr error
}

func (j *journal) State() raft.PersistentState { return raft.PersistentState{} }

func (j *journal) Save(hs *raft.HardState, entries []raft.Entry) error {
	j.events = append(j.events, "save")
	return j.saveErr
}

func (j *journal) Send(raft.Message) { j.events = append(j.events, "send") }

func (j *journal) Apply(e raft.Entry) any {
	j.events = append(j.events, "apply")
	return "applied " + string(e.Data)
}

func newTestReplica(t *testing.T, j *journal, peers ...raft.NodeID) *Replica {
	t.Helper()
	r, err := NewReplica(testRaftConfig(peers...), j, j, j)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestFlushPersistsBeforeSending(t *testing.T) {
	j := &journal{}
	r := newTestReplica(t, j, 1, 2, 3)
	// A vote request in a new term changes the hard state and causes a response.
	r.Step(raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 1})
	if len(j.events) != 0 {
		t.Fatalf("I/O before Flush: %v", j.events)
	}
	if err := r.Flush(); err != nil {
		t.Fatal(err)
	}
	if want := []string{"save", "send"}; !slices.Equal(j.events, want) {
		t.Errorf("events = %v, want %v", j.events, want)
	}
}

func TestFlushSendsNothingAfterFailedSave(t *testing.T) {
	boom := errors.New("boom")
	j := &journal{saveErr: boom}
	r := newTestReplica(t, j, 1, 2, 3)
	r.Step(raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 1})
	if err := r.Flush(); !errors.Is(err, boom) {
		t.Fatalf("err = %v, want boom", err)
	}
	if want := []string{"save"}; !slices.Equal(j.events, want) {
		t.Errorf("events = %v, want %v", j.events, want)
	}
}

func TestSupersededProposal(t *testing.T) {
	j := &journal{}
	r := newTestReplica(t, j, 1, 2, 3)
	step := func(m raft.Message) {
		t.Helper()
		m.To = 1
		r.Step(m)
		if err := r.Flush(); err != nil {
			t.Fatal(err)
		}
	}
	for r.Status().Role != raft.PreCandidate {
		r.Tick()
	}
	step(raft.Message{Type: raft.MsgPreVoteResponse, From: 2, Term: 0})
	step(raft.Message{Type: raft.MsgVoteResponse, From: 2, Term: 1})
	var got []Result
	if err := r.Propose([]byte("x"), func(res Result) { got = append(got, res) }); err != nil {
		t.Fatal(err)
	}
	// The leader of term 2 commits its own entries at indexes 1 and 2.
	step(raft.Message{Type: raft.MsgAppend, From: 3, Term: 2, Commit: 2, Entries: []raft.Entry{
		{Index: 1, Term: 2, Type: raft.EntryNoop}, {Index: 2, Term: 2, Data: []byte("y")},
	}})
	if len(got) != 1 || !errors.Is(got[0].Err, ErrSuperseded) {
		t.Errorf("results = %+v, want one ErrSuperseded", got)
	}
}

func TestProposeRejectsLargeCommand(t *testing.T) {
	r := newTestReplica(t, &journal{}, 1)
	err := r.Propose(bytes.Repeat([]byte("x"), MaxCommandSize+1), nil)
	if !errors.Is(err, ErrCommandTooLarge) {
		t.Errorf("err = %v, want ErrCommandTooLarge", err)
	}
}

// manualClock lets a test decide when ticks happen.
type manualClock struct{ ticks chan time.Time }

func (c manualClock) NewTicker(time.Duration) Ticker { return c }
func (c manualClock) C() <-chan time.Time            { return c.ticks }
func (c manualClock) Stop()                          {}

func startTestNode(t *testing.T, j *journal, peers ...raft.NodeID) (*Node, manualClock) {
	t.Helper()
	clock := manualClock{ticks: make(chan time.Time)}
	n, err := Start(Config{
		ID: 1, Peers: peers, Clock: clock,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, j, j, j)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(n.Stop)
	return n, clock
}

func TestNodeProposeAndStop(t *testing.T) {
	n, clock := startTestNode(t, &journal{}, 1)
	ctx := t.Context()
	if _, err := n.Propose(ctx, []byte("early")); !errors.Is(err, raft.ErrNotLeader) {
		t.Fatalf("before election: err = %v, want ErrNotLeader", err)
	}
	for range 2 * int(defaultElection/defaultTick) {
		clock.ticks <- time.Time{}
	}
	res, err := n.Propose(ctx, []byte("x"))
	if err != nil || res.Value != "applied x" {
		t.Fatalf("Propose = %+v, %v", res, err)
	}
	n.Stop()
	if _, err := n.Propose(ctx, []byte("late")); !errors.Is(err, ErrStopped) {
		t.Errorf("after Stop: err = %v, want ErrStopped", err)
	}
	if n.Err() != nil {
		t.Errorf("Err after Stop = %v, want nil", n.Err())
	}
}

func TestNodeStopsOnStorageFailure(t *testing.T) {
	boom := errors.New("boom")
	n, _ := startTestNode(t, &journal{saveErr: boom}, 1, 2, 3)
	if err := n.Step(t.Context(), raft.Message{Type: raft.MsgVote, From: 2, To: 1, Term: 1}); err != nil {
		t.Fatal(err)
	}
	<-n.Done()
	if !errors.Is(n.Err(), boom) {
		t.Errorf("Err = %v, want boom", n.Err())
	}
}

func TestProposeTimeoutIsUnknownOutcome(t *testing.T) {
	n, clock := startTestNode(t, &journal{}, 1, 2, 3)
	// Win the election by playing the part of node 2, which then goes silent.
	for n.Status().Role != raft.PreCandidate {
		clock.ticks <- time.Time{}
	}
	for _, m := range []raft.Message{
		{Type: raft.MsgPreVoteResponse, From: 2, To: 1, Term: 0},
		{Type: raft.MsgVoteResponse, From: 2, To: 1, Term: 1},
	} {
		if err := n.Step(t.Context(), m); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	_, err := n.Propose(ctx, []byte("x"))
	if !errors.Is(err, ErrUnknownOutcome) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("err = %v, want ErrUnknownOutcome wrapping DeadlineExceeded", err)
	}
}
