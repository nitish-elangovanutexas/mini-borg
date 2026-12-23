package transport

import (
	"fmt"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

// The numeric values of raft.MessageType and raft.EntryType equal those in the
// protobuf schema. TestEnumsMatchSchema enforces it.

func toProto(m raft.Message) *raftpb.Message {
	entries := make([]*raftpb.Entry, len(m.Entries))
	for i, e := range m.Entries {
		entries[i] = &raftpb.Entry{
			Index: uint64(e.Index),
			Term:  uint64(e.Term),
			Type:  raftpb.EntryType(e.Type),
			Data:  e.Data,
		}
	}
	var snapshot *raftpb.Snapshot
	if m.Snapshot != nil {
		snapshot = &raftpb.Snapshot{Id: idToProto(m.Snapshot.ID), Data: m.Snapshot.Data}
	}
	return &raftpb.Message{
		Type:     raftpb.MessageType(m.Type),
		From:     uint64(m.From),
		To:       uint64(m.To),
		Term:     uint64(m.Term),
		Prev:     idToProto(m.Prev),
		Entries:  entries,
		Commit:   uint64(m.Commit),
		Reject:   m.Reject,
		Match:    uint64(m.Match),
		Conflict: idToProto(m.Conflict),
		Snapshot: snapshot,
	}
}

func idToProto(id raft.EntryID) *raftpb.EntryID {
	return &raftpb.EntryID{Index: uint64(id.Index), Term: uint64(id.Term)}
}

// fromProto converts a received message. The core assumes well-formed input, so
// anything a correct peer could not have sent is refused here.
func fromProto(p *raftpb.Message) (raft.Message, error) {
	if p.GetType() < raftpb.MessageType_MESSAGE_TYPE_PRE_VOTE || p.GetType() > raftpb.MessageType_MESSAGE_TYPE_SNAPSHOT {
		return raft.Message{}, fmt.Errorf("transport: unknown message type %d", p.GetType())
	}
	m := raft.Message{
		Type:     raft.MessageType(p.GetType()),
		From:     raft.NodeID(p.GetFrom()),
		To:       raft.NodeID(p.GetTo()),
		Term:     raft.Term(p.GetTerm()),
		Prev:     idFromProto(p.GetPrev()),
		Commit:   raft.Index(p.GetCommit()),
		Reject:   p.GetReject(),
		Match:    raft.Index(p.GetMatch()),
		Conflict: idFromProto(p.GetConflict()),
	}
	if m.Type == raft.MsgSnapshot {
		s := raft.Snapshot{ID: idFromProto(p.GetSnapshot().GetId()), Data: p.GetSnapshot().GetData()}
		if s.ID.Index == 0 || s.ID.Term == 0 || s.ID.Term > m.Term {
			return raft.Message{}, fmt.Errorf("transport: snapshot of %+v in term %d", s.ID, m.Term)
		}
		m.Snapshot = &s
	}
	prev := m.Prev
	for _, pe := range p.GetEntries() {
		if pe.GetType() < raftpb.EntryType_ENTRY_TYPE_COMMAND || pe.GetType() > raftpb.EntryType_ENTRY_TYPE_NOOP {
			return raft.Message{}, fmt.Errorf("transport: unknown entry type %d", pe.GetType())
		}
		e := raft.Entry{
			Index: raft.Index(pe.GetIndex()),
			Term:  raft.Term(pe.GetTerm()),
			Type:  raft.EntryType(pe.GetType()),
			Data:  pe.GetData(),
		}
		if e.Index != prev.Index+1 || e.Term < prev.Term || e.Term > m.Term {
			return raft.Message{}, fmt.Errorf("transport: entry %+v cannot follow %+v in term %d", e.ID(), prev, m.Term)
		}
		m.Entries = append(m.Entries, e)
		prev = e.ID()
	}
	return m, nil
}

func idFromProto(p *raftpb.EntryID) raft.EntryID {
	return raft.EntryID{Index: raft.Index(p.GetIndex()), Term: raft.Term(p.GetTerm())}
}
