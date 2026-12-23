// Command mbworker runs tasks on this machine for a mini-borg control plane.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/executor"
)

func main() {
	hostname, _ := os.Hostname()
	name := flag.String("name", hostname, "unique name of this worker")
	peers := flag.String("peers", "", "control plane nodes, as 1=host:port,2=host:port,...")
	dir := flag.String("dir", "", "directory for task output; one per worker")
	cpu := flag.String("cpu", "", "cores to offer, for example 2.5 (default: all)")
	memory := flag.String("memory", "", "memory to offer, for example 4GiB (default: all)")
	heartbeat := flag.Duration("heartbeat", agent.DefaultHeartbeat, "interval between reports")
	grace := flag.Duration("grace", executor.DefaultGrace, "time between SIGTERM and SIGKILL when a task is stopped")
	flag.Parse()
	if err := run(*name, *peers, *dir, *cpu, *memory, *heartbeat, *grace); err != nil {
		slog.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(name, peerList, dir, cpu, memory string, heartbeat, grace time.Duration) (err error) {
	if err := cluster.ValidateWorkerName(name); err != nil {
		return err
	}
	if dir == "" {
		return errors.New("-dir is required")
	}
	if heartbeat <= 0 {
		return errors.New("-heartbeat must be positive")
	}
	capacity, err := capacity(cpu, memory)
	if err != nil {
		return err
	}
	peers, err := client.ParsePeers(peerList)
	if err != nil {
		return err
	}
	c, err := client.New(peers)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, c.Close()) }()
	exec, err := executor.New(executor.Config{Dir: dir, Grace: grace})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, exec.Close()) }()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	slog.Info("started", "worker", name,
		"cpu", cluster.FormatCPU(capacity.CPUMilli), "memory", cluster.FormatMemory(capacity.MemoryBytes))
	agent.Run(ctx, agent.Config{
		Worker:    cluster.Registration{Worker: name, Capacity: capacity},
		Heartbeat: heartbeat,
	}, c, exec, exec.Ended())
	slog.Info("stopped", "worker", name)
	return nil
}

func capacity(cpu, memory string) (r cluster.Resources, err error) {
	if cpu == "" {
		r.CPUMilli = int64(runtime.NumCPU()) * 1000
	} else if r.CPUMilli, err = cluster.ParseCPU(cpu); err != nil {
		return r, err
	}
	if memory != "" {
		r.MemoryBytes, err = cluster.ParseMemory(memory)
		return r, err
	}
	var info unix.Sysinfo_t
	if err := unix.Sysinfo(&info); err != nil {
		return r, fmt.Errorf("cannot determine memory size, use -memory: %w", err)
	}
	r.MemoryBytes = int64(info.Totalram) * int64(info.Unit)
	return r, nil
}
