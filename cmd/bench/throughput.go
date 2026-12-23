package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

type throughputOptions struct{ jobs, clients, workers int }

// throughput measures how fast the control plane accepts and places jobs. The nodes
// are real processes. The workers run in this process and speak the real protocol,
// but only pretend to start tasks, because the limit of interest is the control
// plane and not how fast one machine creates processes.
//
// A job counts as placed when its worker is told to start it. By then the
// submission and the placement have each been committed by a majority with fsync.
func throughput(nodes, runs int, o throughputOptions) error {
	var rates []float64
	for i := range runs {
		var r throughputResult
		err := withCluster(nodes, func(c *testbed) (err error) {
			r, err = submitAll(c, o)
			return err
		})
		if err != nil {
			return fmt.Errorf("run %d: %w", i+1, err)
		}
		rates = append(rates, r.rate)
		printHeader(fmt.Sprintf("run %d: %d nodes, %d workers, %d clients, %d jobs: %.0f jobs placed per second; latencies in ms",
			i+1, nodes, o.workers, o.clients, o.jobs, r.rate))
		printRow("submission acknowledged", r.acknowledged)
		printRow("worker told to start", r.started)
	}
	slices.Sort(rates)
	fmt.Printf("jobs placed per second: median %.0f, min %.0f, max %.0f\n", rates[(len(rates)-1)/2], rates[0], rates[len(rates)-1])
	return nil
}

type throughputResult struct {
	rate                  float64
	acknowledged, started []time.Duration // since the submission
}

// starts records when each job was started.
type starts struct {
	mu   sync.Mutex
	at   map[cluster.JobID]time.Time
	want int
	done chan struct{}
}

func (s *starts) record(job cluster.JobID) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.at[job]; !ok {
		s.at[job] = time.Now()
		if len(s.at) == s.want {
			close(s.done)
		}
	}
}

// pretender is an agent.Runtime without processes. Its tasks run until stopped.
type pretender struct {
	starts *starts
	ended  chan agent.Ended
}

func (p *pretender) Start(k agent.Key, _ cluster.JobSpec, _ time.Duration) {
	p.starts.record(k.Task.Job)
}

func (p *pretender) Extend(agent.Key, time.Duration) {}

func (p *pretender) Stop(k agent.Key) {
	go func() { p.ended <- agent.Ended{Key: k, Exit: cluster.Exit{Code: -1, Reason: "stopped"}} }()
}

func submitAll(c *testbed, o throughputOptions) (res throughputResult, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	s := &starts{at: map[cluster.JobID]time.Time{}, want: o.jobs, done: make(chan struct{})}

	workersCtx, stopWorkers := context.WithCancel(ctx)
	var workers sync.WaitGroup
	defer workers.Wait()
	defer stopWorkers()
	for i := range o.workers {
		workers.Go(func() {
			runWorker(workersCtx, c, fmt.Sprintf("w%d", i), s)
		})
	}
	if err := waitFor(ctx, func() (bool, error) {
		ws, err := c.client.Workers(ctx)
		return len(ws) == o.workers, err
	}); err != nil {
		return res, err
	}

	type submission struct {
		job          cluster.JobID
		begin, acked time.Time
	}
	perClient := make([][]submission, o.clients)
	errs := make([]error, o.clients)
	ready := make(chan struct{})
	var opened, clients sync.WaitGroup
	for i := range o.clients {
		opened.Add(1)
		clients.Go(func() {
			session, err := c.client.OpenSession(ctx)
			opened.Done()
			if err != nil {
				errs[i] = err
				return
			}
			<-ready
			for n := i; n < o.jobs; n += o.clients {
				begin := time.Now()
				id, err := session.Submit(ctx, cluster.JobSpec{
					Name: "bench", Command: []string{"true"}, Replicas: 1, Strategy: cluster.BestFit,
					Resources: cluster.Resources{CPUMilli: 100, MemoryBytes: 64 << 20},
				})
				if err != nil {
					errs[i] = err
					return
				}
				perClient[i] = append(perClient[i], submission{id, begin, time.Now()})
			}
		})
	}
	opened.Wait()
	begin := time.Now()
	close(ready)
	clients.Wait()
	if err := errors.Join(errs...); err != nil {
		return res, err
	}
	select {
	case <-s.done:
	case <-ctx.Done():
		return res, errors.New("not all jobs were placed")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	last := begin
	for _, at := range s.at {
		if at.After(last) {
			last = at
		}
	}
	for _, subs := range perClient {
		for _, sub := range subs {
			res.acknowledged = append(res.acknowledged, sub.acked.Sub(sub.begin))
			res.started = append(res.started, s.at[sub.job].Sub(sub.begin))
		}
	}
	res.rate = float64(o.jobs) / last.Sub(begin).Seconds()
	return res, nil
}

// runWorker connects one simulated worker that has room for everything.
func runWorker(ctx context.Context, c *testbed, name string, s *starts) {
	p := &pretender{starts: s, ended: make(chan agent.Ended)}
	agent.Run(ctx, agent.Config{
		Worker: cluster.Registration{Worker: name, Capacity: cluster.Resources{CPUMilli: 64_000, MemoryBytes: 256 << 30}},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, c.client, p, p.ended)
}
