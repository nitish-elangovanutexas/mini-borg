package sim

import (
	"encoding/json"
	"fmt"
	"maps"

	"github.com/anishathalye/porcupine"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// kvWorkload replicates a small key-value store. It exists only to give the log an
// application whose behaviour clients can judge. Reads go through the log like
// writes.
type kvWorkload struct {
	w         *World
	ops       []*operation
	lastValue map[string]string // last value any client saw, for useful CAS
}

func newKVWorkload(w *World) workload {
	return &kvWorkload{w: w, lastValue: map[string]string{}}
}

func (l *kvWorkload) start() {
	for i := range 4 {
		c := &client{w: l.w, load: l, id: i + 1, target: raft.NodeID(1 + l.w.rng.IntN(l.w.opts.Nodes))}
		c.think()
	}
}

func (l *kvWorkload) newApp(*simNode) app { return &kvStore{load: l, data: map[string]string{}} }

func (l *kvWorkload) probe() []byte {
	return kvInput{Op: noClient, Kind: opPut, Key: "final", Value: "done"}.encode()
}

// recoveryLimit is generous: it allows for many split votes in a row.
func (l *kvWorkload) recoveryLimit() int64 { return 20 * second }

func (l *kvWorkload) stopFaults()   {}
func (l *kvWorkload) settled() bool { return true }

func (l *kvWorkload) verify() error {
	first := l.w.nodes[0].app.(*kvStore)
	for _, n := range l.w.nodes[1:] {
		if !maps.Equal(n.app.(*kvStore).data, first.data) {
			return fmt.Errorf("nodes 1 and %d applied the same log but hold different data", n.id)
		}
	}
	return l.checkLinearizable()
}

// noClient marks the command that probes recovery, which no client issued.
const noClient = -1

type opKind string

const (
	opGet    opKind = "get"
	opPut    opKind = "put"
	opAppend opKind = "append"
	opCAS    opKind = "cas"
)

type kvInput struct {
	Op     int // identifies the client operation
	Kind   opKind
	Key    string
	Value  string `json:",omitempty"`
	Expect string `json:",omitempty"` // opCAS only
}

type kvOutput struct {
	Value   string // the key's value after the operation
	Swapped bool   // opCAS only
	// Unknown marks an operation whose client never learned the outcome.
	Unknown bool
}

func (in kvInput) String() string {
	if in.Kind == opCAS {
		return fmt.Sprintf("cas(%s, %q -> %q)", in.Key, in.Expect, in.Value)
	}
	return fmt.Sprintf("%s(%s, %q)", in.Kind, in.Key, in.Value)
}

func (in kvInput) encode() []byte {
	b, err := json.Marshal(in)
	if err != nil {
		panic(err)
	}
	return b
}

// next is the sequential specification. The store and the linearizability model
// share it: what is under test is replication, not this function.
func (in kvInput) next(value string) (string, kvOutput) {
	out := kvOutput{}
	switch in.Kind {
	case opPut:
		value = in.Value
	case opAppend:
		value += in.Value
	case opCAS:
		if value == in.Expect {
			value = in.Value
			out.Swapped = true
		}
	}
	out.Value = value
	return value, out
}

type kvStore struct {
	load *kvWorkload
	data map[string]string
}

// Apply implements node.StateMachine.
func (s *kvStore) Apply(e raft.Entry) any {
	var in kvInput
	if err := json.Unmarshal(e.Data, &in); err != nil {
		panic(fmt.Sprintf("sim: undecodable command at %v: %v", e.ID(), err))
	}
	value, out := in.next(s.data[in.Key])
	s.data[in.Key] = value
	if in.Op != noClient {
		if op := s.load.ops[in.Op]; !op.applied {
			op.applied, op.appliedAt = true, s.load.w.now
		}
	}
	return out
}

// Snapshot implements node.StateMachine. JSON objects are written in key order.
func (s *kvStore) Snapshot() []byte {
	b, err := json.Marshal(s.data)
	if err != nil {
		panic(err)
	}
	return b
}

// Restore implements node.StateMachine.
func (s *kvStore) Restore(b []byte) error {
	s.data = map[string]string{}
	return json.Unmarshal(b, &s.data)
}

func (s *kvStore) flushed() {}

// kvModel tells porcupine what a linearizable store may do. Keys are independent
// and are checked separately.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string]int{}
		var parts [][]porcupine.Operation
		for _, op := range history {
			key := op.Input.(kvInput).Key
			i, ok := byKey[key]
			if !ok {
				i = len(parts)
				byKey[key] = i
				parts = append(parts, nil)
			}
			parts[i] = append(parts[i], op)
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		next, want := input.(kvInput).next(state.(string))
		got := output.(kvOutput)
		return got.Unknown || got == want, next
	},
}
