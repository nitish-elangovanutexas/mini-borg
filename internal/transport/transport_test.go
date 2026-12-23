package transport

import (
	"context"
	"net"
	"reflect"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

func TestEnumsMatchSchema(t *testing.T) {
	for core, wire := range map[raft.MessageType]raftpb.MessageType{
		raft.MsgPreVote:         raftpb.MessageType_MESSAGE_TYPE_PRE_VOTE,
		raft.MsgPreVoteResponse: raftpb.MessageType_MESSAGE_TYPE_PRE_VOTE_RESPONSE,
		raft.MsgVote:            raftpb.MessageType_MESSAGE_TYPE_VOTE,
		raft.MsgVoteResponse:    raftpb.MessageType_MESSAGE_TYPE_VOTE_RESPONSE,
		raft.MsgAppend:          raftpb.MessageType_MESSAGE_TYPE_APPEND,
		raft.MsgAppendResponse:  raftpb.MessageType_MESSAGE_TYPE_APPEND_RESPONSE,
		raft.MsgSnapshot:        raftpb.MessageType_MESSAGE_TYPE_SNAPSHOT,
	} {
		if int32(core) != int32(wire) {
			t.Errorf("%v is %d in the core but %d on the wire", core, core, wire)
		}
	}
	if int32(raft.EntryCommand) != int32(raftpb.EntryType_ENTRY_TYPE_COMMAND) ||
		int32(raft.EntryNoop) != int32(raftpb.EntryType_ENTRY_TYPE_NOOP) {
		t.Error("entry types differ between the core and the wire")
	}
}

func appendMessage() raft.Message {
	return raft.Message{
		Type: raft.MsgAppend, From: 1, To: 2, Term: 7,
		Prev: raft.EntryID{Index: 3, Term: 5},
		Entries: []raft.Entry{
			{Index: 4, Term: 5, Data: []byte("x")},
			{Index: 5, Term: 7, Type: raft.EntryNoop},
		},
		Commit: 3,
	}
}

func TestRoundTrip(t *testing.T) {
	response := raft.Message{
		Type: raft.MsgAppendResponse, From: 2, To: 1, Term: 7, Reject: true, Match: 9,
		Prev: raft.EntryID{Index: 3, Term: 5}, Conflict: raft.EntryID{Index: 2, Term: 4},
	}
	snapshot := raft.Message{
		Type: raft.MsgSnapshot, From: 1, To: 2, Term: 7,
		Snapshot: &raft.Snapshot{ID: raft.EntryID{Index: 3, Term: 5}, Data: []byte("state")},
	}
	for _, m := range []raft.Message{appendMessage(), response, snapshot} {
		// A field added to raft.Message but forgotten here would be lost silently.
		got, err := fromProto(toProto(m))
		if err != nil || !reflect.DeepEqual(got, m) {
			t.Errorf("round trip = %+v, %v\nwant %+v", got, err, m)
		}
	}
	covered := map[string]bool{}
	for _, m := range []raft.Message{appendMessage(), response, snapshot} {
		v := reflect.ValueOf(m)
		for i := range v.NumField() {
			if !v.Field(i).IsZero() {
				covered[v.Type().Field(i).Name] = true
			}
		}
	}
	if n := reflect.TypeFor[raft.Message]().NumField(); len(covered) != n {
		t.Errorf("round trip exercises %d of %d message fields: %v", len(covered), n, covered)
	}
}

func TestMalformedMessagesAreRefused(t *testing.T) {
	for name, mutate := range map[string]func(*raftpb.Message){
		"no type":          func(m *raftpb.Message) { m.Type = 0 },
		"unknown type":     func(m *raftpb.Message) { m.Type = 99 },
		"index gap":        func(m *raftpb.Message) { m.Entries[1].Index = 9 },
		"decreasing term":  func(m *raftpb.Message) { m.Entries[1].Term = 4 },
		"term from future": func(m *raftpb.Message) { m.Entries[1].Term = 8 },
		"entry type":       func(m *raftpb.Message) { m.Entries[0].Type = 7 },
		"nil entry":        func(m *raftpb.Message) { m.Entries[0] = nil },
		"no snapshot":      func(m *raftpb.Message) { m.Type = raftpb.MessageType_MESSAGE_TYPE_SNAPSHOT },
		"future snapshot": func(m *raftpb.Message) {
			m.Type = raftpb.MessageType_MESSAGE_TYPE_SNAPSHOT
			m.Snapshot = &raftpb.Snapshot{Id: &raftpb.EntryID{Index: 1, Term: 8}}
		},
	} {
		p := toProto(appendMessage())
		mutate(p)
		if _, err := fromProto(p); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

type chanReceiver chan raft.Message

func (c chanReceiver) Step(ctx context.Context, m raft.Message) error {
	select {
	case c <- m:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func serve(t *testing.T, addr string, r Receiver) (string, *grpc.Server) {
	t.Helper()
	l, err := net.Listen("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	s := grpc.NewServer(ServerOptions()...)
	Register(s, r)
	go func() { _ = s.Serve(l) }()
	t.Cleanup(s.Stop)
	return l.Addr().String(), s
}

// sendUntilReceived resends because delivery is best effort.
func sendUntilReceived(t *testing.T, tr *Transport, inbox chanReceiver) {
	t.Helper()
	deadline := time.After(10 * time.Second)
	for {
		tr.Send(appendMessage())
		select {
		case got := <-inbox:
			if !reflect.DeepEqual(got, appendMessage()) {
				t.Fatalf("received %+v", got)
			}
			return
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatal("message not delivered")
		}
	}
}

func TestReconnectsAfterPeerRestart(t *testing.T) {
	inbox := make(chanReceiver, 1000)
	addr, server := serve(t, "127.0.0.1:0", inbox)
	tr, err := New(1, map[raft.NodeID]string{1: "unused", 2: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer tr.Close()
	sendUntilReceived(t, tr, inbox)

	server.Stop()
	restarted := make(chanReceiver, 1000)
	serve(t, addr, restarted)
	sendUntilReceived(t, tr, restarted)
}

func TestSendNeverBlocks(t *testing.T) {
	// The receiver accepts nothing, so all buffers fill up.
	addr, _ := serve(t, "127.0.0.1:0", make(chanReceiver))
	tr, err := New(1, map[raft.NodeID]string{1: "unused", 2: addr})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		for range 20 * queueLength {
			tr.Send(appendMessage())
		}
		if err := tr.Close(); err != nil {
			t.Error(err)
		}
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Send or Close blocked on a stuck peer")
	}
}
