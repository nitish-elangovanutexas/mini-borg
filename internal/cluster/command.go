package cluster

import (
	"encoding/json"
	"fmt"
	"time"
)

// Command is one entry of the replicated log. At most one operation is set; a
// command without any is a barrier that only proves that the log makes progress.
//
// Commands are JSON because the fsync of a log entry costs far more than its
// encoding, and a readable log is easier to debug.
type Command struct {
	// Session and Seq make Submit and Stop idempotent; see State.applyOnce.
	Session uint64 `json:",omitempty"`
	Seq     uint64 `json:",omitempty"`

	OpenSession bool          `json:",omitempty"`
	Submit      *JobSpec      `json:",omitempty"`
	Stop        JobID         `json:",omitempty"`
	Register    *Registration `json:",omitempty"`
	Lost        *Lost         `json:",omitempty"`
	Place       []Placement   `json:",omitempty"`
	Report      *WorkerReport `json:",omitempty"`
	Renew       []Renewal     `json:",omitempty"`
	// Dead lists executions on lost workers whose processes must be gone by now.
	Dead []Execution `json:",omitempty"`
}

// Registration announces a worker that runs nothing.
type Registration struct {
	Worker   string
	Capacity Resources
	Watchdog bool `json:",omitempty"` // see Worker.Watchdog
	// Previous is the incarnation that this agent had before, or 0 if it does not
	// know. Since the agent runs nothing now, whatever ran under it is gone. The
	// name alone would not prove that: another machine may be using it.
	Previous uint64 `json:",omitempty"`
}

// Renewal records that a worker's report has arrived.
type Renewal struct {
	Worker      string
	Incarnation uint64
	SentAt      time.Duration
}

// Lost declares a worker incarnation dead.
type Lost struct {
	Worker      string
	Incarnation uint64
}

// Placement asks to put a task on a worker.
type Placement struct {
	Task        TaskID
	Worker      string
	Incarnation uint64
}

// Encode serialises a command.
func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(fmt.Sprintf("cluster: encode command: %v", err)) // no field can fail
	}
	return b
}

// Error is a reason to reject a command. It is a string so that a session can
// store it and every replica returns the same one.
type Error string

func (e Error) Error() string { return string(e) }

const (
	ErrNoSuchJob Error = "no such job"
	// ErrSessionExpired means that the session is unknown. The request was not
	// applied now, but an earlier attempt of it may have been.
	ErrSessionExpired Error = "session expired"
	// ErrOutOfOrder means that a later request of the session was applied first.
	// This one was not applied now; its earlier attempts may have been.
	ErrOutOfOrder  Error = "request is older than the latest one of its session"
	ErrBadWorker   Error = "worker needs a name and positive capacity"
	ErrUndecodable Error = "undecodable command"
)

// Result is the outcome of a command.
type Result struct {
	// ID is the job ID for Submit, the session ID for OpenSession and the
	// incarnation for Register.
	ID  uint64 `json:",omitempty"`
	Err Error  `json:",omitempty"`
}
