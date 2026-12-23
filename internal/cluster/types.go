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
	"time"
)

// Limits on user input. They keep commands within node.MaxCommandSize and one
// job from dominating the state.
const (
	MaxReplicas  = 1000
	maxNameBytes = 100
	// MaxReasonBytes bounds Exit.Reason. Workers must cut longer ones.
	MaxReasonBytes = 200
)

// A job may ask that its tasks die when their worker loses contact with the control
// plane; see JobSpec.DisconnectTimeout. The control plane then waits until the old
// process must be dead before it places the task again. It cannot see that death, so
// it has to assume that
//
//   - clocks run at about the same rate (maxClockDrift). They need not agree on the time.
//   - a worker kills in time (KillMargin). That fails if the whole machine sleeps, or
//     is paused like a virtual machine, and goes on after the deadline.
//   - the agent and the watchdog of a task are not both killed while the task survives.
//
// Nothing is assumed about messages or about who leads.
const (
	// maxClockDrift limits how much more one clock measures than another over the same
	// time, as a divisor: 1/100. Quartz clocks stay below 1/10000, and NTP corrects by
	// at most 1/2000.
	maxClockDrift = 100
	// KillMargin is the longest time from the end of the timeout on the worker until
	// the last process of the task is gone. It includes waking up the watchdog.
	KillMargin = 2 * time.Second

	minDisconnectTimeout = time.Second
	maxDisconnectTimeout = 24 * time.Hour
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
	// DisconnectTimeout, if not 0, makes the worker kill a task once it has had no
	// contact with the control plane for this long. In return, a task is never
	// placed again while its old process may still be running. Without it, a lost
	// worker's tasks are placed again at once and may run twice for a while.
	DisconnectTimeout time.Duration `json:",omitempty"`
}

// KilledOnDisconnect reports whether DisconnectTimeout is in use.
func (s JobSpec) KilledOnDisconnect() bool { return s.DisconnectTimeout != 0 }

// DeadAfter returns how long to wait, after the worker was committed as lost, until
// its process must be dead. Every lease of the worker began before that commit; see
// State.renew.
func (s JobSpec) DeadAfter() time.Duration {
	return s.DisconnectTimeout + s.DisconnectTimeout/maxClockDrift + KillMargin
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
	case s.KilledOnDisconnect() && (s.DisconnectTimeout < minDisconnectTimeout || s.DisconnectTimeout > maxDisconnectTimeout):
		return fmt.Errorf("disconnect timeout must be 0 or between %v and %v", minDisconnectTimeout, maxDisconnectTimeout)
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

// Execution identifies one assignment of a task.
type Execution struct {
	Task  TaskID
	Epoch uint64
}

// TaskState is the state of a task. The first four are live, the others final.
type TaskState string

const (
	// Pending tasks wait for a worker with room.
	Pending TaskState = "pending"
	// Assigned tasks hold resources on a worker that has not confirmed them yet.
	Assigned TaskState = "assigned"
	Running  TaskState = "running"
	// Unreachable tasks were on a worker that is lost, and may still run there. They
	// wait until that is impossible. Only jobs with a DisconnectTimeout use this.
	Unreachable TaskState = "unreachable"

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
	// Disconnected means that the worker killed the task because of its
	// DisconnectTimeout. That is not a failure of the task.
	Disconnected bool `json:",omitempty"`
}

// OK reports success.
func (e Exit) OK() bool { return e.Code == 0 && e.Reason == "" && !e.Disconnected }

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
	Lost        int    `json:",omitempty"` // assignments lost with their worker or its connection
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
	// Watchdog says that the worker can kill tasks when it is cut off. It does not
	// get jobs with a DisconnectTimeout otherwise.
	Watchdog bool `json:",omitempty"`
	// Renewed is the SentAt of the latest report whose arrival is committed.
	Renewed time.Duration `json:",omitempty"`

	used  Resources // sum over tasks
	tasks map[TaskID]struct{}
	// changed is the version in which the worker's assignments last changed. After
	// a snapshot was loaded it may be too high, which costs only a comparison.
	changed uint64
}

// Free returns the resources that are not promised to a task.
func (w *Worker) Free() Resources { return w.Capacity.Sub(w.used) }

// Accepts reports whether the worker, if it is alive, is able and has room to run a
// task of a job when it has the given resources left.
func (w *Worker) Accepts(spec JobSpec, free Resources) bool {
	return spec.Resources.Fits(free) && (w.Watchdog || !spec.KilledOnDisconnect())
}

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
	// SentAt is a time on the worker's own clock, taken before the report was sent.
	// The control plane only hands it back; see Assignments.Renewed.
	SentAt time.Duration `json:"-"`
	Tasks  []TaskReport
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
	// Renewed is the SentAt of a report that reached the control plane while this
	// incarnation was valid. The worker counts disconnect timeouts from it.
	Renewed time.Duration
	Tasks   []Assignment
}
