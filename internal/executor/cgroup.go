//go:build linux

package executor

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

const (
	cgroupMount = "/sys/fs/cgroup"

	// cpuPeriod is the interval over which the kernel enforces a CPU limit, in
	// microseconds. It accepts no quota below minCPUQuota.
	cpuPeriod   = 100_000
	minCPUQuota = 1_000
)

// OwnCgroup prepares the cgroup of this process for use as Config.Cgroup. The
// cgroup must have been delegated to the user and contain no other process, as
// in a scope or service of systemd with Delegate=yes.
//
// Only cgroups without processes can pass controllers on to their children, so the
// process moves itself into a child cgroup first.
func OwnCgroup() (string, error) {
	line, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return "", fmt.Errorf("executor: %w", err)
	}
	path, ok := strings.CutPrefix(strings.TrimSpace(string(line)), "0::")
	if !ok || strings.Contains(path, "\n") {
		return "", errors.New("executor: this system does not use cgroups v2 only")
	}
	root := filepath.Join(cgroupMount, path)
	self := filepath.Join(root, "agent")
	if err := os.Mkdir(self, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return "", fmt.Errorf("executor: the cgroup is not delegated to this user: %w", err)
	}
	if err := writeControl(self, "cgroup.procs", strconv.Itoa(os.Getpid())); err != nil {
		return "", err
	}
	if err := passOnControllers(root); err != nil {
		return "", fmt.Errorf("%w (is another process in the same cgroup?)", err)
	}
	return root, nil
}

func passOnControllers(dir string) error {
	return writeControl(dir, "cgroup.subtree_control", "+cpu +memory")
}

func writeControl(dir, file, value string) error {
	// Without O_CREATE: a control file that does not exist must be an error.
	f, err := os.OpenFile(filepath.Join(dir, file), os.O_WRONLY, 0)
	if err != nil {
		return fmt.Errorf("executor: %w", err)
	}
	_, err = f.WriteString(value)
	if err := errors.Join(err, f.Close()); err != nil {
		return fmt.Errorf("executor: write %q: %w", value, err)
	}
	return nil
}

// cgroup is the directory of one control group.
type cgroup string

// newCgroup creates a group with the limits of a task.
func newCgroup(dir string, limit cluster.Resources) (cgroup, error) {
	g := cgroup(dir)
	if err := os.Mkdir(dir, 0o755); err != nil {
		return "", fmt.Errorf("executor: %w", err)
	}
	quota := max(limit.CPUMilli*cpuPeriod/1000, minCPUQuota)
	for _, c := range []struct{ file, value string }{
		{"cpu.max", fmt.Sprintf("%d %d", quota, cpuPeriod)},
		{"memory.max", strconv.FormatInt(limit.MemoryBytes, 10)},
		// If memory runs out, end the whole task instead of one of its processes.
		{"memory.oom.group", "1"},
		// Swap would let a task exceed its limit.
		{"memory.swap.max", "0"},
	} {
		err := writeControl(dir, c.file, c.value)
		if c.file == "memory.swap.max" && errors.Is(err, fs.ErrNotExist) {
			continue // a kernel without swap accounting
		}
		if err != nil {
			return "", errors.Join(err, os.Remove(dir))
		}
	}
	return g, nil
}

// destroy kills everything in the group, also what left its process group or
// session, waits until it is gone, and removes the group.
func (g cgroup) destroy(timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for {
		err := writeControl(string(g), "cgroup.kill", "1")
		if err == nil {
			err = g.remove()
		}
		if err == nil || errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		// Killed processes need a moment to disappear. ENODEV means that a watchdog or
		// the worker is removing the group at this moment.
		if !errors.Is(err, unix.EBUSY) && !errors.Is(err, unix.ENODEV) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(pollInterval)
	}
}

// remove deletes an empty group with its children.
func (g cgroup) remove() error {
	children, err := os.ReadDir(string(g))
	if err != nil {
		return err
	}
	for _, c := range children {
		if c.IsDir() {
			if err := cgroup(filepath.Join(string(g), c.Name())).remove(); err != nil && !errors.Is(err, fs.ErrNotExist) {
				return err
			}
		}
	}
	return unix.Rmdir(string(g))
}

// ranOutOfMemory reports whether the kernel killed the group for its memory use.
func (g cgroup) ranOutOfMemory() bool {
	n, err := g.counter("memory.events", "oom_kill")
	return err == nil && n > 0
}

// counter reads one line of a flat keyed control file.
func (g cgroup) counter(file, key string) (int64, error) {
	b, err := os.ReadFile(filepath.Join(string(g), file))
	if err != nil {
		return 0, err
	}
	for line := range bytes.Lines(b) {
		if name, value, _ := strings.Cut(strings.TrimSpace(string(line)), " "); name == key {
			return strconv.ParseInt(value, 10, 64)
		}
	}
	return 0, fmt.Errorf("executor: no %s in %s", key, file)
}

// setUpCgroups creates the parent group of all tasks and destroys the one that an
// earlier executor on this directory left behind.
//
// The earlier group may be anywhere, because every run of a worker can be in a new
// systemd scope. Its path is therefore stored in the directory. The name of the
// group is derived from the directory, so that a path which is in use by somebody
// else after a reboot is never mistaken for our own.
func (e *Executor) setUpCgroups(parent string) error {
	name := fmt.Sprintf("mini-borg-%.8x", sha256.Sum256([]byte(e.dir)))
	record := filepath.Join(e.dir, "cgroup")
	old, err := os.ReadFile(record)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("executor: %w", err)
	}
	if filepath.Base(string(old)) == name {
		if n, err := cgroup(old).counter("cgroup.events", "populated"); err == nil && n > 0 {
			slog.Info("killing processes of an earlier worker", "cgroup", string(old))
		}
		if err := cgroup(old).destroy(leftoverTimeout); err != nil {
			return fmt.Errorf("executor: tasks of an earlier worker cannot be killed: %w", err)
		}
	}
	if parent == "" {
		if err := os.Remove(record); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("executor: %w", err)
		}
		return nil
	}
	dir := filepath.Join(parent, name)
	// Recorded before it exists, so that a crash in between cannot hide it.
	if err := os.WriteFile(record, []byte(dir), 0o644); err != nil {
		return fmt.Errorf("executor: %w", err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return fmt.Errorf("executor: %w", err)
	}
	if err := passOnControllers(dir); err != nil {
		return err
	}
	e.cgroups = dir
	slog.Info("limits are enforced with cgroups", "path", dir)
	return nil
}
