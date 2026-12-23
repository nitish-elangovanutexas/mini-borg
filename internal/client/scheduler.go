package client

import (
	"context"

	"github.com/nitish-elangovanutexas/mini-borg/internal/agent"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wire"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

// Session submits and stops jobs exactly once, however often a request has to be
// repeated. It is not safe for concurrent use, because the control plane remembers
// only the latest request of a session.
type Session struct {
	c   *Client
	id  uint64
	seq uint64
}

// OpenSession creates a session.
func (c *Client) OpenSession(ctx context.Context) (*Session, error) {
	s := &Session{c: c}
	// Repeating this may create a second session, which is never used and expires.
	err := c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		res, err := c.scheduler(leader).OpenSession(ctx, &clusterpb.OpenSessionRequest{})
		s.id = res.GetSession()
		return err
	})
	if err != nil {
		return nil, err
	}
	return s, nil
}

// Submit creates a job. After an error other than an invalid specification, the
// job may or may not exist.
func (s *Session) Submit(ctx context.Context, spec cluster.JobSpec) (cluster.JobID, error) {
	s.seq++
	req := &clusterpb.SubmitRequest{Session: s.id, Seq: s.seq, Spec: wire.FromSpec(spec)}
	var id cluster.JobID
	err := s.c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		res, err := s.c.scheduler(leader).Submit(ctx, req)
		id = cluster.JobID(res.GetJob())
		return err
	})
	return id, err
}

// Stop asks for all tasks of a job to be ended. It does not wait for them.
func (s *Session) Stop(ctx context.Context, id cluster.JobID) error {
	s.seq++
	req := &clusterpb.StopRequest{Session: s.id, Seq: s.seq, Job: uint64(id)}
	return s.c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		_, err := s.c.scheduler(leader).Stop(ctx, req)
		return err
	})
}

// Jobs returns all jobs that the control plane remembers.
func (c *Client) Jobs(ctx context.Context) ([]*clusterpb.Job, error) {
	var out []*clusterpb.Job
	err := c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		res, err := c.scheduler(leader).ListJobs(ctx, &clusterpb.ListJobsRequest{})
		out = res.GetJobs()
		return err
	})
	return out, err
}

// Job returns one job.
func (c *Client) Job(ctx context.Context, id cluster.JobID) (*clusterpb.Job, error) {
	var out *clusterpb.Job
	err := c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		res, err := c.scheduler(leader).GetJob(ctx, &clusterpb.GetJobRequest{Id: uint64(id)})
		out = res.GetJob()
		return err
	})
	return out, err
}

// Workers returns all workers that ever registered.
func (c *Client) Workers(ctx context.Context) ([]*clusterpb.Worker, error) {
	var out []*clusterpb.Worker
	err := c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		res, err := c.scheduler(leader).ListWorkers(ctx, &clusterpb.ListWorkersRequest{})
		out = res.GetWorkers()
		return err
	})
	return out, err
}

func (c *Client) scheduler(id raft.NodeID) clusterpb.SchedulerClient {
	return clusterpb.NewSchedulerClient(c.conns[id])
}

// Register implements agent.ControlPlane.
func (c *Client) Register(ctx context.Context, r cluster.Registration) (uint64, error) {
	var incarnation uint64
	req := &clusterpb.RegisterRequest{Worker: r.Worker, Capacity: wire.FromResources(r.Capacity)}
	err := c.onLeader(ctx, func(ctx context.Context, leader raft.NodeID) error {
		res, err := clusterpb.NewWorkerGatewayClient(c.conns[leader]).Register(ctx, req)
		incarnation = res.GetIncarnation()
		return err
	})
	return incarnation, err
}

// Connect implements agent.ControlPlane. The stream lasts until ctx ends or the
// node stops leading.
func (c *Client) Connect(ctx context.Context) (agent.Stream, error) {
	leader, err := c.Leader(ctx)
	if err != nil {
		return nil, err
	}
	stream, err := clusterpb.NewWorkerGatewayClient(c.conns[leader]).Connect(ctx)
	if err != nil {
		return nil, err
	}
	return workerStream{stream}, nil
}

type workerStream struct {
	s clusterpb.WorkerGateway_ConnectClient
}

func (w workerStream) Send(r cluster.WorkerReport) error { return w.s.Send(wire.FromReport(r)) }

func (w workerStream) Recv() (cluster.Assignments, error) {
	p, err := w.s.Recv()
	if err != nil {
		return cluster.Assignments{}, err
	}
	return wire.ToAssignments(p), nil
}
