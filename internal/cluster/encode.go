package cluster

import (
	"encoding/json"
	"fmt"
	"maps"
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

// decodeState is the inverse of State.Encode.
func decodeState(b []byte) (*State, error) {
	var e encoded
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, fmt.Errorf("cluster: decode state: %w", err)
	}
	s := newState()
	s.version, s.lastJob, s.finished = e.Version, e.LastJob, e.Finished
	maps.Copy(s.sessions, e.Sessions)
	for _, w := range e.Workers {
		w.tasks, w.changed = map[TaskID]struct{}{}, s.version
		s.workers[w.Name] = w
	}
	for _, j := range e.Jobs { // in ascending order, as the queues need it
		s.jobs[j.ID] = j
		for i, t := range j.Tasks {
			id := TaskID{j.ID, i}
			switch {
			case t.State == Pending:
				s.pending = append(s.pending, id)
			case t.State == Unreachable:
				s.unreachable = append(s.unreachable, id)
			case t.State.Placed():
				w := s.current(t.Worker, t.Incarnation)
				if w == nil {
					return nil, fmt.Errorf("cluster: decode state: task %v is on unknown worker %q", id, t.Worker)
				}
				s.occupy(w, id)
			}
		}
	}
	return s, nil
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
