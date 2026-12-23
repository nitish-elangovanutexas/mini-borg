package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

// NodeID identifies a cluster member. Zero is reserved to mean "nobody".
type NodeID uint64

// None is the absent NodeID: no vote cast, or no leader known.
const None NodeID = 0

// Term is a Raft term. Terms act as a logical clock.
type Term uint64

// Index is a position in the replicated log. The first entry has index 1.
type Index uint64

// EntryType distinguishes client commands from entries Raft creates itself.
type EntryType uint8

const (
	// EntryCommand carries an opaque client command.
	EntryCommand EntryType = iota
	// EntryNoop is appended by every new leader so that it has an entry of its
	// own term to commit. State machines never see it.
	EntryNoop
)

// EntryID names a log entry. By the Log Matching property, two logs that
// contain the same EntryID are identical up to and including that entry.
type EntryID struct {
	Index Index
	Term  Term
}

// Entry is one slot of the replicated log. Entries are immutable once created;
// Data is shared between the log, messages and storage and must not be modified.
type Entry struct {
	Index Index
	Term  Term
	Type  EntryType
	Data  []byte
}

// ID returns the entry's identity.
func (e Entry) ID() EntryID { return EntryID{Index: e.Index, Term: e.Term} }

// HardState is the part of a node's state, besides the log, that must be
// durable before any message that depends on it is sent.
type HardState struct {
	Term Term
	Vote NodeID
}

// Snapshot replaces a prefix of the log by the application state it led to.
type Snapshot struct {
	// ID is the last entry that the snapshot covers. It is zero for the empty
	// state before the first entry.
	ID EntryID
	// Data is opaque to Raft. Like entry data it must not be modified.
	Data []byte
}

// PersistentState is everything a node recovers from stable storage.
type PersistentState struct {
	HardState HardState
	Snapshot  Snapshot
	Entries   []Entry // those after the snapshot
}

// MessageType enumerates the RPCs of the protocol. Requests and responses are
// independent one-way messages; the core never waits for a reply.
type MessageType uint8

const (
	// MsgPreVote asks "would you vote for me in term Term+1?" and changes no
	// durable state on either side.
	MsgPreVote MessageType = iota + 1
	MsgPreVoteResponse
	MsgVote
	MsgVoteResponse
	// MsgAppend is AppendEntries. With no entries it is a heartbeat.
	MsgAppend
	MsgAppendResponse
	// MsgSnapshot is InstallSnapshot. It is answered by a MsgAppendResponse.
	MsgSnapshot
)

func (t MessageType) String() string {
	switch t {
	case MsgPreVote:
		return "PreVote"
	case MsgPreVoteResponse:
		return "PreVoteResponse"
	case MsgVote:
		return "Vote"
	case MsgVoteResponse:
		return "VoteResponse"
	case MsgAppend:
		return "Append"
	case MsgAppendResponse:
		return "AppendResponse"
	case MsgSnapshot:
		return "Snapshot"
	default:
		return fmt.Sprintf("MessageType(%d)", uint8(t))
	}
}

// Message is a protocol message. It is one flat struct rather than one type per
// RPC so that transports, traces and the simulator handle a single value type.
type Message struct {
	Type MessageType
	From NodeID
	To   NodeID
	// Term is always the sender's current term, including for MsgPreVote.
	Term Term

	// Prev is the candidate's last log entry (MsgPreVote, MsgVote) or the entry
	// immediately before Entries (MsgAppend). A MsgAppendResponse echoes
	// Prev.Index so the leader can recognise stale rejections.
	Prev EntryID

	// Entries and Commit are set on MsgAppend.
	Entries []Entry
	Commit  Index

	// Snapshot is set on MsgSnapshot.
	Snapshot *Snapshot

	// Reject is set on responses that refuse the request.
	Reject bool
	// Match is, on a successful MsgAppendResponse, the highest index known to
	// be identical to the leader's log.
	Match Index
	// Conflict is, on a rejected MsgAppendResponse, a hint that lets the leader
	// skip a whole term per round trip. See conflictHint.
	Conflict EntryID
}

// Role is a node's current role.
type Role uint8

const (
	Follower Role = iota
	PreCandidate
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case PreCandidate:
		return "pre-candidate"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return fmt.Sprintf("Role(%d)", uint8(r))
	}
}

// Status is a snapshot of a node's volatile state, for observation only.
type Status struct {
	ID        NodeID
	Term      Term
	Vote      NodeID
	Role      Role
	Leader    NodeID
	LastIndex Index
	Commit    Index
	Applied   Index
	// Base is the last entry that is no longer in memory, and Snapshot the last
	// one that the node's snapshot covers. Base never exceeds Snapshot.
	Base     EntryID
	Snapshot EntryID
}

// Config configures a Raft instance.
type Config struct {
	ID NodeID
	// Peers lists every cluster member, including ID.
	Peers []NodeID
	// ElectionTicks is the minimum election timeout. Actual timeouts are drawn
	// uniformly from [ElectionTicks, 2*ElectionTicks).
	ElectionTicks int
	// HeartbeatTicks is the interval between leader heartbeats.
	HeartbeatTicks int
	// MaxEntriesPerMessage bounds the entries carried by one MsgAppend.
	MaxEntriesPerMessage int
	// Rand is the only source of randomness, used for election timeouts.
	Rand *rand.Rand
}

func (c Config) validate() error {
	switch {
	case c.ID == None:
		return errors.New("raft: ID must be non-zero")
	case !slices.Contains(c.Peers, c.ID):
		return fmt.Errorf("raft: peers %v do not include this node (%d)", c.Peers, c.ID)
	case slices.Contains(c.Peers, None):
		return errors.New("raft: peer IDs must be non-zero")
	case c.HeartbeatTicks <= 0:
		return errors.New("raft: HeartbeatTicks must be positive")
	case c.ElectionTicks <= c.HeartbeatTicks:
		return errors.New("raft: ElectionTicks must exceed HeartbeatTicks")
	case c.MaxEntriesPerMessage <= 0:
		return errors.New("raft: MaxEntriesPerMessage must be positive")
	case c.Rand == nil:
		return errors.New("raft: Rand is required")
	}
	sorted := slices.Sorted(slices.Values(c.Peers))
	if len(slices.Compact(sorted)) != len(c.Peers) {
		return fmt.Errorf("raft: duplicate peer IDs in %v", c.Peers)
	}
	return nil
}
