//go:build linux

package executor

import (
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

var testKey = agent.Key{Task: cluster.TaskID{Job: 7, Index: 1}, Epoch: 2}

func newExecutor(t *testing.T, dir string) *Executor {
	t.Helper()
	e, err := New(Config{Dir: dir, Grace: 200 * time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}

func shell(script string) cluster.JobSpec {
	return cluster.JobSpec{Command: []string{"/bin/sh", "-c", script}}
}

func waitEnd(t *testing.T, e *Executor) cluster.Exit {
	t.Helper()
	select {
	case end := <-e.Ended():
		if end.Key != testKey {
			t.Fatalf("%v ended, want %v", end.Key, testKey)
		}
		return end.Exit
	case <-time.After(10 * time.Second):
		t.Fatal("task did not end")
		return cluster.Exit{}
	}
}

// waitPID reads a process ID that a task writes to its standard output.
func waitPID(t *testing.T, e *Executor) int {
	t.Helper()
	for range 1000 {
		out, _ := os.ReadFile(filepath.Join(e.TaskDir(testKey), "stdout"))
		if line, _, ok := strings.Cut(string(out), "\n"); ok {
			pid, err := strconv.Atoi(line)
			if err != nil {
				t.Fatal(err)
			}
			return pid
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("task printed no process ID")
	return 0
}

// alive reports whether a process exists and is not just a zombie.
func alive(pid int) bool {
	environ, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/environ")
	return err == nil && len(environ) > 0
}

func TestExitsAndOutput(t *testing.T) {
	t.Parallel()
	e := newExecutor(t, t.TempDir())
	for script, want := range map[string]cluster.Exit{
		"echo out; echo err >&2": {},
		"exit 3":                 {Code: 3},
		"kill -9 $$":             {Code: -1, Reason: "killed by SIGKILL"},
	} {
		e.Start(testKey, shell(script), 0)
		if got := waitEnd(t, e); got != want {
			t.Errorf("%q: exit = %+v, want %+v", script, got, want)
		}
	}
	e.Start(testKey, shell("echo out; echo err >&2; echo $"+taskVariable), 0)
	waitEnd(t, e)
	for file, want := range map[string]string{"stdout": "out\n7.1.2\n", "stderr": "err\n"} {
		if got, err := os.ReadFile(filepath.Join(e.TaskDir(testKey), file)); err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", file, got, err, want)
		}
	}
}

func TestCommandThatCannotStart(t *testing.T) {
	t.Parallel()
	e := newExecutor(t, t.TempDir())
	e.Start(testKey, cluster.JobSpec{Command: []string{"/no/such/program"}}, 0)
	if got := waitEnd(t, e); got.OK() || !strings.Contains(got.Reason, "no such file") {
		t.Errorf("exit = %+v", got)
	}
}

func TestStopIsGracefulFirst(t *testing.T) {
	t.Parallel()
	e := newExecutor(t, t.TempDir())
	e.Start(testKey, shell("trap 'exit 5' TERM; echo $$; while :; do sleep 0.01; done"), 0)
	waitPID(t, e)
	e.Stop(testKey)
	e.Stop(testKey)
	if got := waitEnd(t, e); got != (cluster.Exit{Code: 5, Reason: "stopped"}) {
		t.Errorf("exit = %+v", got)
	}
}

func TestStopKillsWhatIgnoresIt(t *testing.T) {
	t.Parallel()
	e := newExecutor(t, t.TempDir())
	e.Start(testKey, shell("trap '' TERM; echo $$; while :; do sleep 0.01; done"), 0)
	pid := waitPID(t, e)
	begin := time.Now()
	e.Stop(testKey)
	if got := waitEnd(t, e); got.Reason != "killed by SIGKILL" {
		t.Errorf("exit = %+v", got)
	}
	if d := time.Since(begin); d < e.grace {
		t.Errorf("killed after %v, before the grace period of %v", d, e.grace)
	}
	if alive(pid) {
		t.Error("the process is still running")
	}
}

// The end of a task releases its resources, so its children must be gone too.
func TestChildrenDoNotOutliveTheTask(t *testing.T) {
	t.Parallel()
	e := newExecutor(t, t.TempDir())
	e.Start(testKey, shell("sleep 1000 & echo $!; exit 0"), 0)
	if got := waitEnd(t, e); !got.OK() {
		t.Errorf("exit = %+v", got)
	}
	if pid := waitPID(t, e); alive(pid) {
		t.Errorf("child %d outlived its task", pid)
	}
}

// An agent that crashes leaves its tasks running. The next one must kill them,
// even those that moved to a session of their own.
func TestLeftoversAreKilled(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	first := newExecutor(t, dir)
	cmd := exec.Command("setsid", "sleep", "1000")
	cmd.Env = append(os.Environ(), first.mark())
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	other := exec.Command("sleep", "1000") // not ours
	if err := other.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Process.Kill(); _ = other.Wait() }()

	if _, err := New(Config{Dir: dir}); err == nil {
		t.Fatal("two executors share a directory")
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	newExecutor(t, dir)
	if err := cmd.Wait(); err == nil || cmd.ProcessState.Sys().(interface{ Signal() unix.Signal }).Signal() != unix.SIGKILL {
		t.Errorf("leftover ended with %v, want SIGKILL", err)
	}
	if !alive(other.Process.Pid) {
		t.Error("an unrelated process was killed")
	}
}
