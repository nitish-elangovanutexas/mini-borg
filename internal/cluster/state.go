package cluster

import (
	"cmp"
	"encoding/json"
	"maps"
	"slices"
)

const (
	// maxSessions bounds the memory for deduplication. The least recently used
	// session goes first. Its client then learns that it cannot know the outcome
	// of a retry; the retry is never applied twice.
	maxSessions = 4096
	// maxFinishedJobs bounds the history that is kept for inspection.
	maxFinishedJobs = 1000
)

// State is the replicated state. It is not safe for concurrent use; see Machine.
type State struct {
	version  uint64 // log index of the latest command
	lastJob  JobID
	jobs     map[JobID]*Job
	workers  map[string]*Worker
	sessions map[uint64]*Session
	finished []JobID // in the order in which they finished

	// Both are derived from jobs and sorted, so the oldest job goes first.
	pending     []TaskID
	unreachable []TaskID
}

func newState() *State {
	return &State{jobs: map[JobID]*Job{}, workers: map[string]*Worker{}, sessions: map[uint64]*Session{}}
}

// Version returns the log index of the latest applied command.
func (s *State) Version() uint64 { return s.version }

// Job returns a job or nil. The caller must not modify it.
func (s *State) Job(id JobID) *Job { return s.jobs[id] }

// Jobs returns all jobs in submission order.
func (s *State) Jobs() []*Job {
	return slices.SortedFunc(maps.Values(s.jobs), func(a, b *Job) int { return cmp.Compare(a.ID, b.ID) })
}

// Worker returns a worker or nil. The caller must not modify it.
func (s *State) Worker(name string) *Worker { return s.workers[name] }

// Workers returns all workers ever registered, by name.
func (s *State) Workers() []*Worker {
	return slices.SortedFunc(maps.Values(s.workers), func(a, b *Worker) int { return cmp.Compare(a.Name, b.Name) })
}

// Pending returns the tasks that wait for a worker, oldest job first. The caller
// must not modify the slice.
func (s *State) Pending() []TaskID { return s.pending }

// Unreachable returns the tasks that may still run on a lost worker and wait for a
// Dead command. The caller must not modify the slice.
func (s *State) Unreachable() []TaskID { return s.unreachable }

// NeedsRenewal reports whether a worker incarnation holds tasks that it will kill
// unless it hears that its reports arrive.
func (s *State) NeedsRenewal(worker string, incarnation uint64) bool {
	w := s.current(worker, incarnation)
	if w == nil {
		return false
	}
	for id := range w.tasks {
		if s.jobs[id.Job].Spec.KilledOnDisconnect() {
			return true
		}
	}
	return false
}

// Assignments returns what a worker incarnation should hold.
func (s *State) Assignments(worker string, incarnation uint64) Assignments {
	a := Assignments{Worker: worker, Incarnation: incarnation, Version: s.version}
	w := s.current(worker, incarnation)
	if w == nil {
		a.Fenced = true
		return a
	}
	a.Renewed = w.Renewed
	for _, id := range w.Tasks() {
		job := s.jobs[id.Job]
		a.Tasks = append(a.Tasks, Assignment{
			Task: id, Epoch: job.Tasks[id.Index].Epoch, Stop: job.StopRequested, Spec: job.Spec,
		})
	}
	return a
}

// AssignmentsChanged returns the version in which the assignments of a worker last
// changed. It is much cheaper than comparing them.
func (s *State) AssignmentsChanged(worker string) uint64 {
	if w := s.workers[worker]; w != nil {
		return w.changed
	}
	return 0
}

// News reduces a report to the parts that would change the state.
func (s *State) News(r WorkerReport) []TaskReport {
	if s.current(r.Worker, r.Incarnation) == nil {
		return nil
	}
	var news []TaskReport
	for _, t := range r.Tasks {
		if task := s.reported(r, t); task != nil && (t.Exit != nil || task.State != Running) {
			news = append(news, t)
		}
	}
	return news
}

// current returns the worker if the incarnation is alive.
func (s *State) current(worker string, incarnation uint64) *Worker {
	if w := s.workers[worker]; w != nil && w.Alive && w.Incarnation == incarnation {
		return w
	}
	return nil
}

// reported returns the task that a report is about, or nil if the report is not
// about the current assignment. A worker that was cut off may finish a task that
// meanwhile runs elsewhere under a higher epoch.
func (s *State) reported(r WorkerReport, t TaskReport) *Task {
	job := s.jobs[t.Task.Job]
	if job == nil || t.Task.Index < 0 || t.Task.Index >= len(job.Tasks) {
		return nil
	}
	task := &job.Tasks[t.Task.Index]
	if !task.State.Placed() || task.Epoch != t.Epoch || task.Worker != r.Worker {
		return nil
	}
	return task
}

// apply executes a command at a log index.
func (s *State) apply(index uint64, c Command) Result {
	s.version = index
	switch {
	case c.OpenSession:
		return s.openSession()
	case c.Submit != nil:
		return s.applyOnce(c, func() Result { return s.submit(*c.Submit) })
	case c.Stop != 0:
		return s.applyOnce(c, func() Result { return s.stop(c.Stop) })
	case c.Register != nil:
		return s.register(*c.Register)
	case c.Lost != nil:
		if s.current(c.Lost.Worker, c.Lost.Incarnation) != nil {
			s.lose(s.workers[c.Lost.Worker])
		}
	case c.Report != nil:
		s.report(*c.Report)
	}
	for _, r := range c.Renew {
		s.renew(r)
	}
	for _, e := range c.Dead {
		s.dead(e)
	}
	for _, p := range c.Place {
		s.place(p)
	}
	return Result{}
}

// openSession names the session after its log index, which is unique forever. An
// evicted session can therefore be recognised instead of being mistaken for a
// new one.
func (s *State) openSession() Result {
	if len(s.sessions) >= maxSessions {
		oldest := uint64(0)
		for id, session := range s.sessions { // UsedAt is unique, so order is irrelevant
			if oldest == 0 || session.UsedAt < s.sessions[oldest].UsedAt {
				oldest = id
			}
		}
		delete(s.sessions, oldest)
	}
	s.sessions[s.version] = &Session{UsedAt: s.version}
	return Result{ID: s.version}
}

// applyOnce runs a client request unless an earlier attempt already ran. The
// answer is part of the replicated state, so any later leader can repeat it.
func (s *State) applyOnce(c Command, run func() Result) Result {
	session := s.sessions[c.Session]
	if session == nil {
		return Result{Err: ErrSessionExpired}
	}
	session.UsedAt = s.version
	switch {
	case c.Seq == session.Seq:
		return session.Result
	case c.Seq < session.Seq:
		return Result{Err: ErrOutOfOrder}
	}
	session.Seq, session.Result = c.Seq, run()
	return session.Result
}

func (s *State) submit(spec JobSpec) Result {
	if err := spec.Validate(); err != nil {
		return Result{Err: Error("invalid job: " + err.Error())}
	}
	s.lastJob++
	job := &Job{ID: s.lastJob, Spec: spec, Tasks: make([]Task, spec.Replicas)}
	s.jobs[job.ID] = job
	for i := range job.Tasks {
		s.requeue(TaskID{job.ID, i})
	}
	return Result{ID: uint64(job.ID)}
}

// stop ends waiting tasks at once. Placed tasks keep their resources until the
// worker reports that the process is gone or the worker itself is lost. Unreachable
// ones stay so until they are dead.
func (s *State) stop(id JobID) Result {
	job := s.jobs[id]
	if job == nil {
		return Result{Err: ErrNoSuchJob}
	}
	if !job.Finished() {
		job.StopRequested = true
		for i := range job.Tasks {
			if t := &job.Tasks[i]; t.State == Pending {
				s.finish(TaskID{id, i}, Stopped)
			} else if t.State.Placed() {
				s.workers[t.Worker].changed = s.version
			}
		}
	}
	return Result{ID: uint64(id)}
}

func (s *State) register(r Registration) Result {
	if ValidateWorkerName(r.Worker) != nil || r.Capacity.CPUMilli <= 0 || r.Capacity.MemoryBytes <= 0 {
		return Result{Err: ErrBadWorker}
	}
	if old := s.workers[r.Worker]; old != nil && old.Alive {
		s.lose(old)
	}
	if r.Previous != 0 {
		for _, id := range slices.Clone(s.unreachable) {
			if t := s.jobs[id.Job].Tasks[id.Index]; t.Worker == r.Worker && t.Incarnation == r.Previous {
				s.dead(Execution{id, t.Epoch})
			}
		}
	}
	s.workers[r.Worker] = &Worker{
		Name: r.Worker, Capacity: r.Capacity, Incarnation: s.version, Alive: true, Watchdog: r.Watchdog,
		tasks: map[TaskID]struct{}{}, changed: s.version,
	}
	return Result{ID: s.version}
}

// lose gives up the tasks of a worker. The processes may still be running if only
// the network failed. Usually the tasks return to the queue at once: the old
// processes are stale from then on, because the next placement raises the epoch.
// Tasks with a DisconnectTimeout wait for their old process to die.
func (s *State) lose(w *Worker) {
	w.Alive = false
	w.changed = s.version
	for _, id := range w.Tasks() {
		job := s.jobs[id.Job]
		task := &job.Tasks[id.Index]
		task.Lost++
		s.unplace(w, id)
		if job.Spec.KilledOnDisconnect() {
			task.State = Unreachable
			s.unreachable = insert(s.unreachable, id)
		} else {
			s.requeue(id)
		}
	}
}

// requeue lets a task without a process run again, unless its job was stopped.
func (s *State) requeue(id TaskID) {
	job := s.jobs[id.Job]
	if job.StopRequested {
		s.finish(id, Stopped)
	} else {
		job.Tasks[id.Index].State = Pending
		s.pending = insert(s.pending, id)
	}
}

// renew extends the lease of a worker, which is its permission to run tasks with a
// DisconnectTimeout. Because the lease is renewed by a command, and only while the
// incarnation is valid, every lease that a lost worker can have learned of began
// before the loss was committed. An answer that a leader gives on its own would not
// ensure that: it may have been deposed without knowing.
func (s *State) renew(r Renewal) {
	if w := s.current(r.Worker, r.Incarnation); w != nil && r.SentAt > w.Renewed {
		w.Renewed = r.SentAt
		w.changed = s.version
	}
}

// dead records that an execution on a lost worker has ended. The proposer waited
// for JobSpec.DeadAfter, and that stays true whoever leads by now.
func (s *State) dead(e Execution) {
	at, waiting := slices.BinarySearchFunc(s.unreachable, e.Task, TaskID.Compare)
	if !waiting || s.jobs[e.Task.Job].Tasks[e.Task.Index].Epoch != e.Epoch {
		return
	}
	s.unreachable = slices.Delete(s.unreachable, at, at+1)
	s.requeue(e.Task)
}

// place assigns a task if it still waits and the worker still has room.
func (s *State) place(p Placement) {
	at, waiting := slices.BinarySearchFunc(s.pending, p.Task, TaskID.Compare)
	w := s.current(p.Worker, p.Incarnation)
	if !waiting || w == nil {
		return
	}
	job := s.jobs[p.Task.Job]
	if !w.Accepts(job.Spec, w.Free()) {
		return
	}
	s.pending = slices.Delete(s.pending, at, at+1)
	task := &job.Tasks[p.Task.Index]
	task.State = Assigned
	task.Epoch++
	task.Worker, task.Incarnation = w.Name, w.Incarnation
	s.occupy(w, p.Task)
}

func (s *State) report(r WorkerReport) {
	w := s.current(r.Worker, r.Incarnation)
	if w == nil {
		return
	}
	for _, t := range r.Tasks {
		task := s.reported(r, t)
		if task == nil {
			continue
		}
		if t.Exit == nil {
			task.State = Running
			continue
		}
		job := s.jobs[t.Task.Job]
		s.unplace(w, t.Task)
		task.LastExit = t.Exit
		switch {
		case job.StopRequested:
			s.finish(t.Task, Stopped)
		case t.Exit.Disconnected:
			task.Lost++
			s.requeue(t.Task)
		case t.Exit.OK():
			s.finish(t.Task, Succeeded)
		default:
			task.Failures++
			if task.Failures > job.Spec.MaxRetries {
				s.finish(t.Task, Failed)
			} else {
				s.requeue(t.Task)
			}
		}
	}
}

// finish moves an unplaced task to a final state. It forgets the oldest finished
// job once there are too many.
func (s *State) finish(id TaskID, state TaskState) {
	if at, waiting := slices.BinarySearchFunc(s.pending, id, TaskID.Compare); waiting {
		s.pending = slices.Delete(s.pending, at, at+1)
	}
	job := s.jobs[id.Job]
	job.Tasks[id.Index].State = state
	if !job.Finished() {
		return
	}
	s.finished = append(s.finished, id.Job)
	if len(s.finished) > maxFinishedJobs {
		delete(s.jobs, s.finished[0])
		s.finished = s.finished[1:]
	}
}

// insert adds a task to a sorted list.
func insert(list []TaskID, id TaskID) []TaskID {
	at, _ := slices.BinarySearchFunc(list, id, TaskID.Compare)
	return slices.Insert(list, at, id)
}

func (s *State) occupy(w *Worker, id TaskID) {
	w.changed = s.version
	w.tasks[id] = struct{}{}
	w.used = w.used.Add(s.jobs[id.Job].Spec.Resources)
}

func (s *State) unplace(w *Worker, id TaskID) {
	w.changed = s.version
	delete(w.tasks, id)
	w.used = w.used.Sub(s.jobs[id.Job].Spec.Resources)
}

func sortedKeys[K comparable, V any](m map[K]V, compare func(K, K) int) []K {
	return slices.SortedFunc(maps.Keys(m), compare)
}

// decode parses a command. Undecodable commands must be rejected in the same way
// by every replica, so they are an ordinary result and not a crash.
func decode(data []byte) (Command, bool) {
	var c Command
	err := json.Unmarshal(data, &c)
	return c, err == nil
}
