// Package cluster is the replicated state of the scheduler: jobs, their tasks,
// workers and client sessions.
//
// Every control plane node applies the same commands in the same order, so
// applying must depend on nothing but the state and the command: no clock, no
// randomness, no map iteration whose order matters. Time enters only as decisions
// that the leader has already made, such as "worker w is lost".
//
// The leader that proposes a command may be out of date by the time the command
// commits. Therefore proposals are requests, not facts: apply checks each one
// against the current state and rejects what no longer fits. That check, and not
// the leader's care, is what prevents overcommit and double placement.
package cluster

import (
	"fmt"
	"slices"
)

// Limits on user input. They keep commands within node.MaxCommandSize and one
// job from dominating the state.
const (
	MaxReplicas  = 1000
	maxNameBytes = 100
	// MaxReasonBytes bounds Exit.Reason. Workers must cut longer ones.
	MaxReasonBytes = 200
)

// Resources is an amount of CPU and memory.
type Resources struct {
	CPUMilli    int64 // thousandths of a core
	MemoryBytes int64
}

// Add returns r + o.
func (r Resources) Add(o Resources) Resources {
	return Resources{r.CPUMilli + o.CPUMilli, r.MemoryBytes + o.MemoryBytes}
}

// Sub returns r - o.
func (r Resources) Sub(o Resources) Resources {
	return Resources{r.CPUMilli - o.CPUMilli, r.MemoryBytes - o.MemoryBytes}
}

// Fits reports whether r can be taken out of free.
func (r Resources) Fits(free Resources) bool {
	return r.CPUMilli <= free.CPUMilli && r.MemoryBytes <= free.MemoryBytes
}

// Strategy selects how the scheduler ranks workers that have room for a task.
type Strategy string

const (
	// BestFit fills workers up, which keeps large gaps free for large tasks.
	BestFit Strategy = "best-fit"
	// Spread keeps the replicas of a job on different workers where possible.
	Spread Strategy = "spread"
)

// JobSpec is what a user submits.
type JobSpec struct {
	Name    string
	Command []string
	// Replicas is the number of identical tasks to run.
	Replicas  int
	Resources Resources // per task
	Strategy  Strategy
	// MaxRetries is how often each task may be run again after it failed by
	// itself. Losing a worker does not count.
	MaxRetries int
}

// Validate checks a spec. It runs before a job is proposed and again when it is
// applied, because the log may contain commands from a different version.
func (s JobSpec) Validate() error {
	switch {
	case s.Name == "" || len(s.Name) > maxNameBytes:
		return fmt.Errorf("name must have 1 to %d bytes", maxNameBytes)
	case len(s.Command) == 0 || s.Command[0] == "":
		return fmt.Errorf("command is empty")
	case s.Replicas < 1 || s.Replicas > MaxReplicas:
		return fmt.Errorf("replicas must be between 1 and %d", MaxReplicas)
	case s.Resources.CPUMilli <= 0 || s.Resources.MemoryBytes <= 0:
		return fmt.Errorf("cpu and memory must be positive")
	case s.Strategy != BestFit && s.Strategy != Spread:
		return fmt.Errorf("unknown strategy %q", s.Strategy)
	case s.MaxRetries < 0:
		return fmt.Errorf("retries must not be negative")
	}
	return nil
}

// ValidateWorkerName restricts names to characters that are safe in file names
// and take one byte in a command.
func ValidateWorkerName(name string) error {
	if len(name) == 0 || len(name) > maxNameBytes {
		return fmt.Errorf("worker name must have 1 to %d bytes", maxNameBytes)
	}
	for _, c := range name {
		ok := c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.'
		if !ok {
			return fmt.Errorf("worker name %q may contain only letters, digits, '-', '_' and '.'", name)
		}
	}
	return nil
}

// JobID identifies a job. IDs are assigned in submission order and never reused.
type JobID uint64

// TaskID identifies one replica of a job.
type TaskID struct {
	Job   JobID
	Index int
}

func (t TaskID) String() string { return fmt.Sprintf("%d.%d", t.Job, t.Index) }

// Compare orders tasks by age of their job.
func (t TaskID) Compare(o TaskID) int {
	switch {
	case t.Job != o.Job:
		if t.Job < o.Job {
			return -1
		}
		return 1
	default:
		return t.Index - o.Index
	}
}

// TaskState is the state of a task. The first three are live, the others final.
type TaskState string

const (
	// Pending tasks wait for a worker with room.
	Pending TaskState = "pending"
	// Assigned tasks hold resources on a worker that has not confirmed them yet.
	Assigned TaskState = "assigned"
	Running  TaskState = "running"

	Succeeded TaskState = "succeeded"
	Failed    TaskState = "failed"
	Stopped   TaskState = "stopped"
)

// Placed reports whether the task holds resources on a worker.
func (s TaskState) Placed() bool { return s == Assigned || s == Running }

// Final reports whether the task will never run again.
func (s TaskState) Final() bool { return s == Succeeded || s == Failed || s == Stopped }

// Exit says how a process ended.
type Exit struct {
	Code int
	// Reason explains exits that the code alone does not, such as a signal or a
	// command that could not be started.
	Reason string `json:",omitempty"`
}

// OK reports success.
func (e Exit) OK() bool { return e.Code == 0 && e.Reason == "" }

// Task is one replica of a job.
type Task struct {
	State TaskState
	// Epoch counts the assignments of this task. A process belongs to the pair
	// (task, epoch), so whatever an earlier assignment left behind can always be
	// told apart from the current one.
	Epoch uint64 `json:",omitempty"`
	// Worker and Incarnation say where the latest assignment is or was.
	Worker      string `json:",omitempty"`
	Incarnation uint64 `json:",omitempty"`
	Failures    int    `json:",omitempty"` // exits with an error
	Lost        int    `json:",omitempty"` // assignments lost with their worker
	LastExit    *Exit  `json:",omitempty"`
}

// Job is a submitted job. Tasks[i] has the ID {ID, i}.
type Job struct {
	ID   JobID
	Spec JobSpec
	// StopRequested is set by the user and never cleared.
	StopRequested bool `json:",omitempty"`
	Tasks         []Task
}

// Finished reports whether no task will run again.
func (j *Job) Finished() bool {
	return !slices.ContainsFunc(j.Tasks, func(t Task) bool { return !t.State.Final() })
}

// Count returns the number of tasks in a state.
func (j *Job) Count(state TaskState) int {
	n := 0
	for _, t := range j.Tasks {
		if t.State == state {
			n++
		}
	}
	return n
}

// Summary describes the job as a whole in one word.
func (j *Job) Summary() string {
	switch {
	case !j.Finished() && j.StopRequested:
		return "stopping"
	case j.Count(Assigned)+j.Count(Running) > 0:
		return "running"
	case !j.Finished():
		return "pending"
	case j.StopRequested:
		return "stopped"
	case j.Count(Failed) > 0:
		return "failed"
	default:
		return "succeeded"
	}
}

// Worker is a machine that runs tasks.
type Worker struct {
	Name     string
	Capacity Resources
	// Incarnation is the log index of the registration. An agent registers only
	// while it runs nothing, so everything placed on an earlier incarnation is
	// known to be gone.
	Incarnation uint64
	Alive       bool

	used  Resources // sum over tasks
	tasks map[TaskID]struct{}
	// changed is the version in which the worker's assignments last changed. After
	// a snapshot was loaded it may be too high, which costs only a comparison.
	changed uint64
}

// Free returns the resources that are not promised to a task.
func (w *Worker) Free() Resources { return w.Capacity.Sub(w.used) }

// Tasks returns the tasks placed here, oldest first.
func (w *Worker) Tasks() []TaskID { return sortedKeys(w.tasks, TaskID.Compare) }

// Session makes the requests of one client idempotent.
type Session struct {
	// Seq and Result belong to the latest request that was applied.
	Seq    uint64
	Result Result
	// UsedAt is the log index of the latest use, for eviction.
	UsedAt uint64
}

// TaskReport is what a worker knows about one assignment.
type TaskReport struct {
	Task  TaskID
	Epoch uint64
	Exit  *Exit `json:",omitempty"` // nil while the process runs
}

// WorkerReport is a worker's account of everything it holds.
type WorkerReport struct {
	Worker      string
	Incarnation uint64
	Tasks       []TaskReport
}

// Assignment tells a worker what to do about one task.
type Assignment struct {
	Task  TaskID
	Epoch uint64
	// Stop means that the task must end. The worker still has to report the exit;
	// until then the task keeps its resources.
	Stop bool
	Spec JobSpec
}

// Assignments is everything a worker incarnation should hold.
type Assignments struct {
	Worker      string
	Incarnation uint64
	// Version is the log index of the state this was computed from. A worker
	// ignores any version lower than one it has seen, which makes answers from
	// deposed leaders and overtaken messages harmless.
	Version uint64
	// Fenced means that this incarnation is no longer valid: its tasks were
	// given to others. The worker must stop everything and register again.
	Fenced bool
	Tasks  []Assignment
}
