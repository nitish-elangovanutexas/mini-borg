//go:build linux

// Package executor runs tasks as Linux processes. It implements agent.Runtime.
//
// Every task runs in its own process group, so that a request to stop also reaches
// the children it started, and in its own cgroup, which limits its CPU and memory and
// which contains all descendants of its processes. An execution is reported as ended only when all its
// processes are gone, because until then its resources are in use.
//
// This is protection against mistakes and not against malice: tasks run as the user of
// the worker, who may also move processes between these cgroups.
//
// Without cgroups nothing is limited, and the process group has to tell which
// processes belong to a task. One that moved to another group is then missed.
//
// After a crash of the agent, the next executor on the same directory kills the
// survivors before anything new starts. It finds them by the recorded path of their
// cgroup, and by a mark in their environment.
//
// Tasks that must not outlive the contact to the control plane cannot depend on that.
// Each of them has a watchdog; see watchdog.go.
package executor

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

const (
	// DefaultGrace is the time between SIGTERM and SIGKILL.
	DefaultGrace = 5 * time.Second

	markVariable = "MINI_BORG_WORKER_DIR"
	taskVariable = "MINI_BORG_TASK"

	// leftoverTimeout bounds the wait for killed leftovers to disappear.
	leftoverTimeout = 10 * time.Second
	// lockTimeout bounds the wait for the lock of an earlier worker.
	lockTimeout  = 500 * time.Millisecond
	pollInterval = 2 * time.Millisecond
)

// Config configures an Executor.
type Config struct {
	// Dir holds the output of tasks. It must not be shared by two executors.
	Dir   string
	Grace time.Duration // default DefaultGrace
	// Cgroup is the cgroup below which tasks get theirs; see OwnCgroup. If it is
	// empty, CPU and memory limits are not enforced.
	Cgroup string
}

// Executor runs processes. Start and Stop may be called from one goroutine while
// another receives from Ended.
type Executor struct {
	dir     string
	grace   time.Duration
	cgroups string // the parent of all tasks' cgroups, or empty
	lock    *os.File
	ended   chan agent.Ended

	mu    sync.Mutex
	procs map[agent.Key]*process
}

type process struct {
	stop     chan struct{} // closed to ask for the end
	stopOnce sync.Once
	extend   chan time.Duration // holds the latest deadline that was not passed on yet
}

// New locks the directory and kills processes left behind by an earlier executor.
func New(cfg Config) (*Executor, error) {
	dir, err := filepath.Abs(cfg.Dir)
	if err != nil {
		return nil, fmt.Errorf("executor: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "tasks"), 0o755); err != nil {
		return nil, fmt.Errorf("executor: %w", err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, "lock"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("executor: %w", err)
	}
	if err := acquire(lock); err != nil {
		return nil, errors.Join(fmt.Errorf("executor: %s is in use by another worker: %w", dir, err), lock.Close())
	}
	e := &Executor{
		dir: dir, grace: cfg.Grace, lock: lock,
		ended: make(chan agent.Ended),
		procs: map[agent.Key]*process{},
	}
	if e.grace == 0 {
		e.grace = DefaultGrace
	}
	if err := errors.Join(e.setUpCgroups(cfg.Cgroup), e.killLeftovers()); err != nil {
		return nil, errors.Join(err, lock.Close())
	}
	return e, nil
}

// acquire locks a file. A lock can outlive its owner for a moment: a child that was
// just forked shares it until it executes its program. Such a lock must not keep a
// restarted worker from starting.
func acquire(f *os.File) error {
	deadline := time.Now().Add(lockTimeout)
	for {
		err := unix.Flock(int(f.Fd()), unix.LOCK_EX|unix.LOCK_NB)
		if !errors.Is(err, unix.EWOULDBLOCK) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(pollInterval)
	}
}

// Close releases the directory. Nothing may be running any more.
func (e *Executor) Close() error {
	var err error
	if e.cgroups != "" {
		err = cgroup(e.cgroups).destroy(leftoverTimeout)
	}
	return errors.Join(err, e.lock.Close())
}

// Ended delivers the end of every execution exactly once.
func (e *Executor) Ended() <-chan agent.Ended { return e.ended }

// TaskDir is the working directory of an execution. It contains the files stdout
// and stderr.
func (e *Executor) TaskDir(k agent.Key) string {
	return filepath.Join(e.dir, "tasks", fmt.Sprintf("%v.%d", k.Task, k.Epoch))
}

// Start implements agent.Runtime.
func (e *Executor) Start(k agent.Key, spec cluster.JobSpec, deadline time.Duration) {
	p := &process{stop: make(chan struct{}), extend: make(chan time.Duration, 1)}
	e.mu.Lock()
	e.procs[k] = p
	e.mu.Unlock()
	go func() {
		exit := e.run(k, spec, deadline, p)
		e.mu.Lock()
		delete(e.procs, k)
		e.mu.Unlock()
		if len(exit.Reason) > cluster.MaxReasonBytes {
			exit.Reason = exit.Reason[:cluster.MaxReasonBytes]
		}
		slog.Info("task ended", "task", k.Task, "epoch", k.Epoch, "code", exit.Code, "reason", exit.Reason)
		e.ended <- agent.Ended{Key: k, Exit: exit}
	}()
}

// Stop implements agent.Runtime.
func (e *Executor) Stop(k agent.Key) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if p := e.procs[k]; p != nil {
		p.stopOnce.Do(func() { close(p.stop) })
	}
}

// Extend implements agent.Runtime.
func (e *Executor) Extend(k agent.Key, deadline time.Duration) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if p := e.procs[k]; p != nil {
		select {
		case <-p.extend:
		default:
		}
		p.extend <- deadline // has room, since only the holder of mu fills it
	}
}

// run executes a task to its end.
func (e *Executor) run(k agent.Key, spec cluster.JobSpec, deadline time.Duration, p *process) cluster.Exit {
	group, err := e.newGroup(k, spec.Resources)
	if err != nil {
		return cluster.Exit{Code: -1, Reason: "cannot start: " + err.Error()}
	}
	var dog *watchdog // nil if there is no deadline
	if deadline != 0 {
		// It has to watch before there is anything to kill.
		if dog, err = startWatchdog(group, deadline); err != nil {
			if group != "" {
				err = errors.Join(err, group.destroy(leftoverTimeout))
			}
			return cluster.Exit{Code: -1, Reason: "cannot start: " + err.Error()}
		}
	}
	cmd, err := e.start(k, spec, group)
	if err != nil {
		if group != "" {
			err = errors.Join(err, group.destroy(leftoverTimeout))
		}
		if dog.close() {
			return disconnected(spec) // before the task could start
		}
		return cluster.Exit{Code: -1, Reason: "cannot start: " + err.Error()}
	}
	slog.Info("task started", "task", k.Task, "epoch", k.Epoch, "pid", cmd.Process.Pid)
	pid := cmd.Process.Pid

	// Wait without reaping. While the leader is a zombie its process group ID
	// cannot be reused, so signals to the group cannot hit a stranger.
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		for {
			err := unix.Waitid(unix.P_PID, pid, nil, unix.WEXITED|unix.WNOWAIT, nil)
			if !errors.Is(err, unix.EINTR) {
				return
			}
		}
	}()
	stopped := false
	var stop <-chan struct{} = p.stop
	var grace <-chan time.Time
wait:
	for {
		select {
		case <-exited:
			break wait
		case <-dog.ended():
			break wait // it killed the task, or it can no longer do so
		case <-grace:
			break wait
		case deadline := <-p.extend:
			dog.extend(deadline)
		case <-stop:
			stopped, stop = true, nil
			_ = unix.Kill(-pid, unix.SIGTERM)
			grace = time.After(e.grace)
		}
	}
	// Children that outlived the task's first process, or everything after the
	// grace period.
	outOfMemory := false
	if group == "" {
		for unix.Kill(-pid, unix.SIGKILL) == nil && othersInGroup(pid) {
			time.Sleep(pollInterval)
		}
	} else {
		outOfMemory = group.ranOutOfMemory()
		for err := group.destroy(leftoverTimeout); err != nil; err = group.destroy(leftoverTimeout) {
			// The resources are still in use, so the end must not be reported.
			slog.Error("task cannot be killed", "task", k.Task, "epoch", k.Epoch, "err", err)
			time.Sleep(time.Second)
		}
	}
	<-exited
	_ = cmd.Wait() // reaps; the state says more than the error

	exit := describe(cmd.ProcessState)
	if outOfMemory && exit.Code == -1 {
		exit.Reason = "out of memory: used more than " + cluster.FormatMemory(spec.Resources.MemoryBytes)
	}
	if dog.close() && exit.Code == -1 {
		exit = disconnected(spec)
	}
	if stopped && exit.Reason == "" {
		exit.Reason = "stopped"
	}
	return exit
}

// newGroup creates the cgroup of an execution. It is empty if they are not in use.
func (e *Executor) newGroup(k agent.Key, limit cluster.Resources) (cgroup, error) {
	if e.cgroups == "" {
		return "", nil
	}
	return newCgroup(filepath.Join(e.cgroups, filepath.Base(e.TaskDir(k))), limit)
}

func (e *Executor) start(k agent.Key, spec cluster.JobSpec, group cgroup) (*exec.Cmd, error) {
	dir := e.TaskDir(k)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	stdout, err := os.Create(filepath.Join(dir, "stdout"))
	if err != nil {
		return nil, err
	}
	defer stdout.Close() // the child keeps its own descriptor
	stderr, err := os.Create(filepath.Join(dir, "stderr"))
	if err != nil {
		return nil, err
	}
	defer stderr.Close()

	cmd := exec.Command(spec.Command[0], spec.Command[1:]...)
	cmd.Dir = dir
	cmd.Stdout, cmd.Stderr = stdout, stderr
	cmd.Env = append(os.Environ(), e.mark(), fmt.Sprintf("%s=%v.%d", taskVariable, k.Task, k.Epoch))
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if group != "" {
		// The process is created inside the group. Moving it there later would leave
		// a moment in which it is not limited and could start children outside.
		d, err := os.Open(string(group))
		if err != nil {
			return nil, err
		}
		defer d.Close()
		cmd.SysProcAttr.UseCgroupFD, cmd.SysProcAttr.CgroupFD = true, int(d.Fd())
	}
	return cmd, cmd.Start()
}

func disconnected(spec cluster.JobSpec) cluster.Exit {
	return cluster.Exit{Code: -1, Reason: "killed: no contact with the control plane for " + spec.DisconnectTimeout.String(), Disconnected: true}
}

func describe(st *os.ProcessState) cluster.Exit {
	ws := st.Sys().(syscall.WaitStatus)
	if ws.Signaled() {
		return cluster.Exit{Code: -1, Reason: "killed by " + unix.SignalName(ws.Signal())}
	}
	return cluster.Exit{Code: ws.ExitStatus()}
}

// othersInGroup reports whether a process group has live members besides its
// leader, which may be a zombie that is waiting to be reaped.
func othersInGroup(group int) bool {
	found := false
	eachProcess(func(pid int) bool {
		if pid == group {
			return true
		}
		stat, err := os.ReadFile(fmt.Sprintf("/proc/%d/stat", pid))
		if err != nil {
			return true
		}
		// The command name is in parentheses and may contain anything. After it
		// come the state, the parent and the process group.
		fields := bytes.Fields(stat[bytes.LastIndexByte(stat, ')')+1:])
		if len(fields) > 2 && string(fields[2]) == strconv.Itoa(group) && fields[0][0] != 'Z' {
			found = true
		}
		return !found
	})
	return found
}

func eachProcess(f func(pid int) bool) {
	dirs, _ := os.ReadDir("/proc")
	for _, d := range dirs {
		if pid, err := strconv.Atoi(d.Name()); err == nil && !f(pid) {
			return
		}
	}
}

func (e *Executor) mark() string { return markVariable + "=" + e.dir }

// killLeftovers ends all processes that carry this executor's mark, wherever in
// the process tree they are now.
func (e *Executor) killLeftovers() error {
	mark := []byte(e.mark())
	deadline := time.Now().Add(leftoverTimeout)
	for {
		var found []int
		eachProcess(func(pid int) bool {
			environ, err := os.ReadFile(fmt.Sprintf("/proc/%d/environ", pid)) // empty for zombies
			if err != nil || pid == os.Getpid() {
				return true
			}
			for variable := range bytes.SplitSeq(environ, []byte{0}) {
				if bytes.Equal(variable, mark) {
					found = append(found, pid)
					_ = unix.Kill(pid, unix.SIGKILL)
				}
			}
			return true
		})
		if len(found) == 0 {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("executor: processes %v of an earlier worker cannot be killed", found)
		}
		slog.Info("killing processes of an earlier worker", "pids", found)
		time.Sleep(pollInterval)
	}
}
