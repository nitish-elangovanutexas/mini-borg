//go:build linux

package executor

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

// These tests need a delegated cgroup, which `make test-cgroups` provides. There
// a missing cgroup is a failure; elsewhere the tests are skipped.
const cgroupTests = "MINI_BORG_CGROUP_TESTS"

// allocate makes this binary, run as a task, use that many MiB and then exit.
const allocate = "MINI_BORG_TEST_ALLOCATE"

func TestMain(m *testing.M) {
	WatchdogMain()
	if dir := os.Getenv(actAsWorker); dir != "" {
		worker(dir)
	}
	if s := os.Getenv(allocate); s != "" {
		mib, err := strconv.Atoi(s)
		if err != nil {
			panic(err)
		}
		block := make([]byte, mib<<20)
		for i := 0; i < len(block); i += 4096 {
			block[i] = 1
		}
		fmt.Println("allocated", len(block))
		os.Exit(0)
	}
	os.Exit(m.Run())
}

var ownCgroup = sync.OnceValues(OwnCgroup)

func newIsolatedExecutor(t *testing.T, dir string) *Executor {
	t.Helper()
	if os.Getenv(cgroupTests) == "" {
		t.Skip("run with `make test-cgroups`")
	}
	parent, err := ownCgroup()
	if err != nil {
		t.Fatal(err)
	}
	e, err := New(Config{Dir: dir, Grace: 200 * time.Millisecond, Cgroup: parent})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.Close() })
	return e
}

func limited(cpuMilli, mib int64, script string) cluster.JobSpec {
	spec := shell(script)
	spec.Resources = cluster.Resources{CPUMilli: cpuMilli, MemoryBytes: mib << 20}
	return spec
}

func (e *Executor) testGroup(k agent.Key) cgroup {
	return cgroup(filepath.Join(e.cgroups, filepath.Base(e.TaskDir(k))))
}

// cores measures how many cores a task uses.
func cores(t *testing.T, g cgroup, over time.Duration) float64 {
	t.Helper()
	usage := func() (time.Time, int64) {
		n, err := g.counter("cpu.stat", "usage_usec")
		if err != nil {
			t.Fatal(err)
		}
		return time.Now(), n
	}
	t0, u0 := usage()
	time.Sleep(over)
	t1, u1 := usage()
	return float64(u1-u0) / float64(t1.Sub(t0).Microseconds())
}

// Two busy processes get as much CPU as the task asked for, and no more. The same
// program with a higher limit uses more, so it is the limit that holds it back.
func TestCPULimit(t *testing.T) {
	const spin = "echo $$; while :; do :; done & while :; do :; done"
	for _, c := range []struct {
		milli    int64
		min, max float64
	}{
		{200, 0.10, 0.23},
		{1500, 0.50, 1.60},
	} {
		e := newIsolatedExecutor(t, t.TempDir())
		e.Start(testKey, limited(c.milli, 64, spin), 0)
		waitPID(t, e)
		got := cores(t, e.testGroup(testKey), 1500*time.Millisecond)
		t.Logf("limit %d milli-cores: used %.3f cores", c.milli, got)
		if got < c.min || got > c.max {
			t.Errorf("limit %d milli-cores: used %.3f cores, want %.2f to %.2f", c.milli, got, c.min, c.max)
		}
		e.Stop(testKey)
		waitEnd(t, e)
	}
}

// The same program succeeds or is killed, depending only on its limit. Another
// task on the same worker does not notice.
func TestMemoryLimit(t *testing.T) {
	e := newIsolatedExecutor(t, t.TempDir())
	neighbour := agent.Key{Task: cluster.TaskID{Job: 8}, Epoch: 1}
	e.Start(neighbour, limited(100, 64, "sleep 1000"), 0)

	// The memory is used by a child, but the whole task has to end.
	script := fmt.Sprintf("%s=100 %s; echo survived", allocate, os.Args[0])
	e.Start(testKey, limited(1000, 200, script), 0)
	if got := waitEnd(t, e); !got.OK() {
		t.Errorf("100 MiB with a limit of 200 MiB: exit = %+v", got)
	}
	e.Start(testKey, limited(1000, 50, script), 0)
	if got, want := waitEnd(t, e), (cluster.Exit{Code: -1, Reason: "out of memory: used more than 50MiB"}); got != want {
		t.Errorf("100 MiB with a limit of 50 MiB: exit = %+v, want %+v", got, want)
	}
	if out, err := os.ReadFile(filepath.Join(e.TaskDir(testKey), "stdout")); err != nil || len(out) != 0 {
		t.Errorf("output of the killed task: %q, %v", out, err)
	}

	select {
	case end := <-e.Ended():
		t.Fatalf("the other task ended as well: %+v", end)
	default:
	}
	e.Stop(neighbour)
	if end := <-e.Ended(); end.Key != neighbour || end.Exit.Reason != "killed by SIGTERM" {
		t.Errorf("the other task ended with %+v", end)
	}
}

// A process can leave its process group and its session, but not its cgroup.
func TestEscapedChildrenAreKilled(t *testing.T) {
	e := newIsolatedExecutor(t, t.TempDir())
	e.Start(testKey, limited(1000, 64, "env -i setsid sleep 1000 & echo $!; sleep 0.1"), 0)
	if got := waitEnd(t, e); !got.OK() {
		t.Errorf("exit = %+v", got)
	}
	if pid := waitPID(t, e); alive(pid) {
		t.Errorf("process %d outlived its task", pid)
	}
	if _, err := os.Stat(string(e.testGroup(testKey))); !os.IsNotExist(err) {
		t.Errorf("the cgroup of the task still exists (err = %v)", err)
	}
}

// After a crash of the agent, the tasks are found by their cgroup even if they
// removed every other trace.
func TestLeftoverCgroupIsDestroyed(t *testing.T) {
	dir := t.TempDir()
	first := newIsolatedExecutor(t, dir)
	// A process in a group that the first executor does not watch, like all of them
	// after a crash. It carries no mark in its environment.
	orphan := exec.Command("env", "-i", "setsid", "sleep", "1000")
	if err := orphan.Start(); err != nil {
		t.Fatal(err)
	}
	g, err := newCgroup(filepath.Join(first.cgroups, "9.0.1"), cluster.Resources{CPUMilli: 100, MemoryBytes: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if err := writeControl(string(g), "cgroup.procs", strconv.Itoa(orphan.Process.Pid)); err != nil {
		t.Fatal(err)
	}
	if err := first.lock.Close(); err != nil { // as if the process had died
		t.Fatal(err)
	}

	second := newIsolatedExecutor(t, dir)
	if err := orphan.Wait(); err == nil || !strings.Contains(err.Error(), "killed") {
		t.Errorf("the leftover process ended with %v, want it killed", err)
	}
	second.Start(testKey, limited(1000, 64, "true"), 0)
	if got := waitEnd(t, second); !got.OK() {
		t.Errorf("exit after recovery = %+v", got)
	}
}
