package sim

import (
	"encoding/json"
	"fmt"

	"github.com/anishathalye/porcupine"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// The key-value store exists only to give tests an application whose behaviour
// clients can judge. Reads go through the log like writes.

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

type kvStore struct{ data map[string]string }

func (s *kvStore) apply(e raft.Entry) (kvInput, kvOutput) {
	var in kvInput
	if err := json.Unmarshal(e.Data, &in); err != nil {
		panic(fmt.Sprintf("sim: undecodable command at %v: %v", e.ID(), err))
	}
	value, out := in.next(s.data[in.Key])
	s.data[in.Key] = value
	return in, out
}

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
