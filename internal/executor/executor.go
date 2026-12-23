//go:build linux

// Package executor runs tasks as Linux processes. It implements agent.Runtime.
//
// Every task runs in its own process group, so that stopping it also reaches the
// children it started. An execution is reported as ended only when the whole
// group is gone, because until then its resources are in use.
//
// All processes carry the executor's directory in their environment. After a
// crash of the agent, the next executor on the same directory finds the survivors
// by that mark and kills them before anything new starts.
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
}

// Executor runs processes. Start and Stop may be called from one goroutine while
// another receives from Ended.
type Executor struct {
	dir   string
	grace time.Duration
	lock  *os.File
	ended chan agent.Ended

	mu    sync.Mutex
	procs map[agent.Key]*process
}

type process struct {
	stop     chan struct{} // closed to ask for the end
	stopOnce sync.Once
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
	if err := e.killLeftovers(); err != nil {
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
func (e *Executor) Close() error { return e.lock.Close() }

// Ended delivers the end of every execution exactly once.
func (e *Executor) Ended() <-chan agent.Ended { return e.ended }

// TaskDir is the working directory of an execution. It contains the files stdout
// and stderr.
func (e *Executor) TaskDir(k agent.Key) string {
	return filepath.Join(e.dir, "tasks", fmt.Sprintf("%v.%d", k.Task, k.Epoch))
}

// Start implements agent.Runtime.
func (e *Executor) Start(k agent.Key, spec cluster.JobSpec) {
	p := &process{stop: make(chan struct{})}
	e.mu.Lock()
	e.procs[k] = p
	e.mu.Unlock()
	go func() {
		exit := e.run(k, spec, p.stop)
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

// run executes a task to its end.
func (e *Executor) run(k agent.Key, spec cluster.JobSpec, stop <-chan struct{}) cluster.Exit {
	cmd, err := e.start(k, spec)
	if err != nil {
		return cluster.Exit{Code: -1, Reason: "cannot start: " + err.Error()}
	}
	slog.Info("task started", "task", k.Task, "epoch", k.Epoch, "pid", cmd.Process.Pid)
	group := cmd.Process.Pid

	// Wait without reaping. While the leader is a zombie its process group ID
	// cannot be reused, so signals to the group cannot hit a stranger.
	exited := make(chan struct{})
	go func() {
		defer close(exited)
		for {
			err := unix.Waitid(unix.P_PID, group, nil, unix.WEXITED|unix.WNOWAIT, nil)
			if !errors.Is(err, unix.EINTR) {
				return
			}
		}
	}()
	stopped := false
	select {
	case <-exited:
	case <-stop:
		stopped = true
		_ = unix.Kill(-group, unix.SIGTERM)
		select {
		case <-exited:
		case <-time.After(e.grace):
		}
	}
	// Children that outlived the task's first process, or everything after the
	// grace period.
	for unix.Kill(-group, unix.SIGKILL) == nil && othersInGroup(group) {
		time.Sleep(pollInterval)
	}
	<-exited
	_ = cmd.Wait() // reaps; the state says more than the error

	exit := describe(cmd.ProcessState)
	if stopped && exit.Reason == "" {
		exit.Reason = "stopped"
	}
	return exit
}

func (e *Executor) start(k agent.Key, spec cluster.JobSpec) (*exec.Cmd, error) {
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
	return cmd, cmd.Start()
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
		slog.Info("killed processes of an earlier worker", "pids", found)
		time.Sleep(pollInterval)
	}
}
