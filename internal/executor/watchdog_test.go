//go:build linux

package executor

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

// stubborn ignores SIGTERM and has a child that left the process group and session.
const stubborn = "trap '' TERM; setsid sleep 1000 & echo $!; while :; do sleep 0.01; done"

func mortal(script string) cluster.JobSpec {
	spec := limited(1000, 64, script)
	spec.DisconnectTimeout = time.Second
	return spec
}

func waitUntilDead(pid int, limit time.Duration) bool {
	for deadline := time.Now().Add(limit); time.Now().Before(deadline); time.Sleep(pollInterval) {
		if !alive(pid) {
			return true
		}
	}
	return false
}

func TestDeadlineCanBeExtendedAndKills(t *testing.T) {
	e := newIsolatedExecutor(t, t.TempDir())
	begin := Clock()
	e.Start(testKey, mortal(stubborn), begin+500*time.Millisecond)
	pid := waitPID(t, e)
	e.Extend(testKey, begin+700*time.Millisecond)
	e.Extend(testKey, begin+1200*time.Millisecond)
	time.Sleep(begin + 900*time.Millisecond - Clock())
	if !alive(pid) {
		t.Fatal("the task was killed although its deadline had been extended")
	}
	exit := waitEnd(t, e)
	late := Clock() - begin - 1200*time.Millisecond
	t.Logf("the task was gone %v after its deadline", late)
	if !exit.Disconnected || exit.Code != -1 {
		t.Errorf("exit = %+v, want it marked as disconnected", exit)
	}
	if alive(pid) || late < 0 || late > cluster.KillMargin {
		t.Errorf("child alive = %v, %v after the deadline", alive(pid), late)
	}
}

// A task that ends by itself has its own result, and its watchdog goes as well.
func TestDeadlineDoesNotChangeOtherExits(t *testing.T) {
	e := newIsolatedExecutor(t, t.TempDir())
	e.Start(testKey, mortal("exit 3"), Clock()+time.Hour)
	if got, want := waitEnd(t, e), (cluster.Exit{Code: 3}); got != want {
		t.Errorf("exit = %+v, want %+v", got, want)
	}
	// A lease that ended before the task could begin.
	e.Start(testKey, mortal("echo ran; sleep 1000"), 1)
	if got := waitEnd(t, e); !got.Disconnected {
		t.Errorf("exit = %+v, want it marked as disconnected", got)
	}
}

// Without cgroups a task could leave a process behind, so the promise cannot be kept.
func TestDeadlineNeedsCgroups(t *testing.T) {
	e := newExecutor(t, t.TempDir())
	e.Start(testKey, mortal("true"), Clock()+time.Hour)
	if got := waitEnd(t, e); got.OK() || !strings.Contains(got.Reason, "needs cgroups") {
		t.Errorf("exit = %+v", got)
	}
}

func TestTaskDoesNotOutliveItsWatchdog(t *testing.T) {
	e := newIsolatedExecutor(t, t.TempDir())
	e.Start(testKey, mortal(stubborn), Clock()+time.Hour)
	pid := waitPID(t, e)
	killed := false
	eachProcess(func(p int) bool {
		line, _ := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", p))
		if strings.HasPrefix(string(line), watchdogName+"\x00"+string(e.testGroup(testKey))) {
			killed = unix.Kill(p, unix.SIGKILL) == nil
		}
		return !killed
	})
	if !killed {
		t.Fatal("found no watchdog")
	}
	if exit := waitEnd(t, e); !exit.Disconnected || alive(pid) {
		t.Errorf("exit = %+v, child alive = %v", exit, alive(pid))
	}
}

// actAsWorker makes this binary run an executor in the given directory. The cgroup
// and the time until the deadline follow in other variables.
const (
	actAsWorker    = "MINI_BORG_TEST_WORKER"
	workerCgroup   = "MINI_BORG_TEST_CGROUP"
	workerDeadline = "MINI_BORG_TEST_DEADLINE"
)

func worker(dir string) {
	e, err := New(Config{Dir: dir, Cgroup: os.Getenv(workerCgroup)})
	if err != nil {
		panic(err)
	}
	lease, err := time.ParseDuration(os.Getenv(workerDeadline))
	if err != nil {
		panic(err)
	}
	e.Start(testKey, mortal(stubborn), Clock()+lease)
	select {}
}

// The case for which the watchdog is a process of its own: the worker is in no
// condition to kill anything, and no new one is started.
func TestTaskDiesWithoutItsWorker(t *testing.T) {
	for _, c := range []struct {
		name   string
		signal unix.Signal
		lease  time.Duration
		within time.Duration
	}{
		{"worker is killed", unix.SIGKILL, time.Hour, cluster.KillMargin},
		{"worker hangs", unix.SIGSTOP, 1500 * time.Millisecond, 1500*time.Millisecond + cluster.KillMargin},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			e := newIsolatedExecutor(t, t.TempDir()) // only for its cgroup and helpers
			e.dir = dir
			cmd := exec.Command("/proc/self/exe")
			cmd.Env = append(os.Environ(), actAsWorker+"="+dir, workerCgroup+"="+e.cgroups, workerDeadline+"="+c.lease.String())
			cmd.Stderr = os.Stderr
			begin := time.Now()
			if err := cmd.Start(); err != nil {
				t.Fatal(err)
			}
			defer func() { _ = cmd.Process.Kill(); _ = cmd.Wait() }()
			pid := waitPID(t, e)
			if err := cmd.Process.Signal(c.signal); err != nil {
				t.Fatal(err)
			}
			if c.signal == unix.SIGSTOP {
				if time.Sleep(200 * time.Millisecond); !alive(pid) && time.Since(begin) < c.lease {
					t.Fatal("the task died before its deadline")
				}
			}
			if !waitUntilDead(pid, c.within) {
				t.Errorf("process %d is still alive", pid)
			}
		})
	}
}
