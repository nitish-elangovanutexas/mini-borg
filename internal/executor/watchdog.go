//go:build linux

package executor

import (
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"strconv"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

// A watchdog is a separate process that kills one task at a deadline, or as soon as
// the worker that started it is gone. The worker cannot do this itself: when it
// hangs, is suspended or was killed, its tasks go on, and the control plane, which
// has stopped hearing from it, is about to start them somewhere else.
//
// The worker holds one end of a pipe. It writes later deadlines, 8 bytes each, for as
// long as it is in contact with the control plane. The kernel closes the pipe when the
// worker dies.
type watchdog struct {
	cmd  *exec.Cmd
	pipe *os.File
	done chan struct{} // closed when the process has ended
}

// watchdogName is the first argument by which a watchdog recognises itself.
const watchdogName = "mini-borg-watchdog"

// Clock returns the time since the machine was started. Unlike the clock behind
// time.Time it goes on while the machine sleeps, as the clocks of others do.
func Clock() time.Duration {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_BOOTTIME, &ts); err != nil {
		panic(fmt.Sprintf("executor: read clock: %v", err)) // Linux has had it since 2.6.39
	}
	return time.Duration(ts.Nano())
}

func startWatchdog(group cgroup, deadline time.Duration) (*watchdog, error) {
	if group == "" {
		return nil, errors.New("a disconnect timeout needs cgroups")
	}
	r, w, err := os.Pipe() // tasks do not inherit it
	if err != nil {
		return nil, err
	}
	defer r.Close()
	d := &watchdog{pipe: w, done: make(chan struct{})}
	// The same program, even if its file has been replaced in the meantime.
	d.cmd = exec.Command("/proc/self/exe")
	d.cmd.Args = []string{watchdogName, string(group), strconv.FormatInt(int64(deadline), 10)}
	d.cmd.Stdin, d.cmd.Stderr = r, os.Stderr
	// A signal for the worker's process group, such as Ctrl-C, is not for this one.
	d.cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := d.cmd.Start(); err != nil {
		return nil, errors.Join(err, w.Close())
	}
	go func() {
		defer close(d.done)
		_ = d.cmd.Wait() // however it ended, it protects nobody any more
	}()
	return d, nil
}

// extend passes on a later deadline. If that fails, the task dies too early, which is
// the safe side.
func (d *watchdog) extend(deadline time.Duration) {
	if d == nil {
		return
	}
	// So few bytes are written as a whole or not at all.
	_ = d.pipe.SetWriteDeadline(time.Now().Add(100 * time.Millisecond))
	if _, err := d.pipe.Write(binary.NativeEndian.AppendUint64(nil, uint64(deadline))); err != nil {
		slog.Error("cannot extend the deadline of a task", "err", err)
	}
}

// ended is closed when the watchdog has ended. That is never the case for nil.
func (d *watchdog) ended() <-chan struct{} {
	if d == nil {
		return nil
	}
	return d.done
}

// close ends the watchdog of a task that is gone. It reports whether the watchdog had
// ended before, which is why the task is gone.
func (d *watchdog) close() (fired bool) {
	if d == nil {
		return false
	}
	_ = d.pipe.Close()
	<-d.done
	return d.cmd.ProcessState.ExitCode() != 0
}

// The exit codes of a watchdog. Any other means that it could not do its duty.
const (
	exitReleased = 0 // the pipe was closed
	exitFired    = 3 // the deadline has passed
)

// WatchdogMain turns this process into a watchdog if it was started as one, and does
// not return then. Programs that use an Executor must call it first in main.
func WatchdogMain() {
	if os.Args[0] != watchdogName {
		return
	}
	if len(os.Args) != 3 {
		slog.Error("a watchdog is not started by hand")
		os.Exit(1)
	}
	group := cgroup(os.Args[1])
	code := exitReleased
	deadline, err := strconv.ParseInt(os.Args[2], 10, 64)
	if err == nil {
		code, err = waitForDeadline(time.Duration(deadline))
	}
	if err != nil {
		slog.Error("watchdog failed, killing the task", "err", err)
		code = 1
	}
	// Removing the group makes sure that nothing can start in it later, for example
	// if the worker was suspended just before it wanted to start the task.
	for err := group.destroy(leftoverTimeout); err != nil; err = group.destroy(leftoverTimeout) {
		slog.Error("task cannot be killed", "cgroup", string(group), "err", err)
		time.Sleep(pollInterval)
	}
	os.Exit(code)
}

// waitForDeadline returns when the latest deadline read from stdin has passed or
// stdin was closed. The task has to be killed in any case, also after an error.
func waitForDeadline(deadline time.Duration) (code int, err error) {
	// Go's own timers stand still while the machine sleeps.
	timer, err := unix.TimerfdCreate(unix.CLOCK_BOOTTIME, unix.TFD_CLOEXEC)
	if err != nil {
		return 0, err
	}
	buf := make([]byte, 8*64)
	for {
		at := unix.ItimerSpec{Value: unix.NsecToTimespec(int64(max(deadline, 1)))}
		if err := unix.TimerfdSettime(timer, unix.TFD_TIMER_ABSTIME, &at, nil); err != nil {
			return 0, err
		}
		fds := []unix.PollFd{{Fd: int32(timer), Events: unix.POLLIN}, {Fd: 0, Events: unix.POLLIN}}
		if _, err := unix.Poll(fds, -1); errors.Is(err, unix.EINTR) {
			continue
		} else if err != nil {
			return 0, err
		}
		if fds[0].Revents != 0 {
			// A later deadline may have arrived at the same time. Whoever sent it knows
			// that the task may die, and the deadline that has passed is the valid one.
			return exitFired, nil
		}
		n, err := unix.Read(0, buf)
		switch {
		case errors.Is(err, unix.EINTR):
		case err != nil:
			return 0, err
		case n < 8:
			return exitReleased, nil // the worker is gone, or the task is
		default:
			n -= n % 8
			deadline = max(deadline, time.Duration(binary.NativeEndian.Uint64(buf[n-8:n])))
		}
	}
}
