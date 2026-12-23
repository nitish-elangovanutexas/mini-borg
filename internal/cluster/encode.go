package cluster

import (
	"encoding/json"
	"fmt"
)

// encoded is the serialised form of a State. It leaves out what can be derived.
// encoding/json writes maps in key order, so equal states have equal encodings.
type encoded struct {
	Version  uint64
	LastJob  JobID
	Jobs     []*Job
	Workers  []*Worker
	Sessions map[uint64]*Session
	Finished []JobID
}

// Encode serialises the state. Replicas with the same version return the same
// bytes.
func (s *State) Encode() []byte {
	b, err := json.Marshal(encoded{
		Version: s.version, LastJob: s.lastJob, Jobs: s.Jobs(), Workers: s.Workers(),
		Sessions: s.sessions, Finished: s.finished,
	})
	if err != nil {
		panic(fmt.Sprintf("cluster: encode state: %v", err)) // no field can fail
	}
	return b
}
