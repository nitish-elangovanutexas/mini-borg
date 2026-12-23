package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/controller"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

const recoveryWorkers = 3

// recovery kills a worker again and again, and measures the time until the control
// plane knows that its task runs on another one. Workers run real processes in
// cgroups. The killed worker is then restarted, and the next trial uses a new job.
func recovery(c *testbed, trials int, disconnectTimeout time.Duration) error {
	for i := range recoveryWorkers {
		if err := c.startWorker(fmt.Sprintf("w%d", i+1)); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(trials+1)*trialTimeout)
	defer cancel()
	session, err := c.client.OpenSession(ctx)
	if err != nil {
		return err
	}
	var placed, running []time.Duration
	for i := range trials {
		p, r, err := killWorker(ctx, c, session, disconnectTimeout)
		if err != nil {
			return fmt.Errorf("trial %d: %w", i+1, err)
		}
		placed, running = append(placed, p), append(running, r)
	}
	printHeader(fmt.Sprintf("%d nodes, %d workers, %d worker kills, worker timeout %v, heartbeats every %v, disconnect timeout %v: ms after SIGKILL",
		len(c.client.IDs()), recoveryWorkers, trials, controller.DefaultWorkerTimeout, agent.DefaultHeartbeat, disconnectTimeout))
	printRow("task placed elsewhere", placed)
	printRow("task runs again", running)
	return nil
}

func (c *testbed) startWorker(name string) error {
	return c.start(name, "scripts/with-cgroup.sh", "bin/mbworker", "-name", name, "-peers", c.peers,
		"-dir", c.dir+"/"+name, "-cpu", "2", "-memory", "1GiB")
}

// killWorker is one trial.
func killWorker(ctx context.Context, c *testbed, session *client.Session, disconnectTimeout time.Duration) (placed, running time.Duration, err error) {
	ctx, cancel := context.WithTimeout(ctx, trialTimeout)
	defer cancel()
	if err := waitFor(ctx, func() (bool, error) {
		workers, err := c.client.Workers(ctx)
		alive := 0
		for _, w := range workers {
			if w.Alive {
				alive++
			}
		}
		return alive == recoveryWorkers, err
	}); err != nil {
		return 0, 0, fmt.Errorf("workers are not ready: %w", err)
	}
	id, err := session.Submit(ctx, cluster.JobSpec{
		Name: "victim", Command: []string{"sleep", "100000"}, Replicas: 1, Strategy: cluster.Spread,
		Resources:         cluster.Resources{CPUMilli: 1000, MemoryBytes: 64 << 20},
		DisconnectTimeout: disconnectTimeout,
	})
	if err != nil {
		return 0, 0, err
	}
	var before *clusterpb.Task
	task := func() (*clusterpb.Task, error) {
		job, err := c.client.Job(ctx, id)
		if err != nil {
			return nil, err
		}
		return job.Tasks[0], nil
	}
	if err := waitFor(ctx, func() (ok bool, err error) {
		before, err = task()
		return err == nil && before.State == string(cluster.Running), err
	}); err != nil {
		return 0, 0, fmt.Errorf("the task does not start: %w", err)
	}
	// Do not kill in step with the heartbeats.
	time.Sleep(time.Duration(rand.Int64N(int64(agent.DefaultHeartbeat))))

	begin := time.Now()
	c.kill(before.Worker)
	if err := waitFor(ctx, func() (bool, error) {
		now, err := task()
		if err != nil || now.Epoch == before.Epoch {
			return false, err
		}
		if placed == 0 {
			placed = time.Since(begin)
		}
		running = time.Since(begin)
		return now.State == string(cluster.Running), nil
	}); err != nil {
		return 0, 0, fmt.Errorf("the task was not recovered: %w", err)
	}
	if err := session.Stop(ctx, id); err != nil {
		return 0, 0, err
	}
	return placed, running, c.startWorker(before.Worker)
}

func waitFor(ctx context.Context, cond func() (bool, error)) error {
	for {
		if ok, err := cond(); err != nil || ok {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(pollInterval):
		}
	}
}
