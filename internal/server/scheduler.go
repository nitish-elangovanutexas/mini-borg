package server

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wire"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

// schedulerService is the API for users.
type schedulerService struct {
	clusterpb.UnimplementedSchedulerServer
	s *Server
}

func (a *schedulerService) OpenSession(ctx context.Context, _ *clusterpb.OpenSessionRequest) (*clusterpb.OpenSessionResponse, error) {
	res, err := a.s.commit(ctx, cluster.Command{OpenSession: true})
	if err != nil {
		return nil, err
	}
	return &clusterpb.OpenSessionResponse{Session: res.ID}, nil
}

func (a *schedulerService) Submit(ctx context.Context, req *clusterpb.SubmitRequest) (*clusterpb.SubmitResponse, error) {
	spec := wire.ToSpec(req.GetSpec())
	if err := spec.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	res, err := a.s.commit(ctx, cluster.Command{Session: req.GetSession(), Seq: req.GetSeq(), Submit: &spec})
	if err != nil {
		return nil, err
	}
	return &clusterpb.SubmitResponse{Job: res.ID}, nil
}

func (a *schedulerService) Stop(ctx context.Context, req *clusterpb.StopRequest) (*clusterpb.StopResponse, error) {
	if req.GetJob() == 0 {
		return nil, status.Error(codes.NotFound, cluster.ErrNoSuchJob.Error())
	}
	_, err := a.s.commit(ctx, cluster.Command{Session: req.GetSession(), Seq: req.GetSeq(), Stop: cluster.JobID(req.GetJob())})
	if err != nil {
		return nil, err
	}
	return &clusterpb.StopResponse{}, nil
}

func (a *schedulerService) ListJobs(ctx context.Context, _ *clusterpb.ListJobsRequest) (*clusterpb.ListJobsResponse, error) {
	out := &clusterpb.ListJobsResponse{}
	err := a.s.read(ctx, func(s *cluster.State) {
		for _, j := range s.Jobs() {
			out.Jobs = append(out.Jobs, wire.FromJob(j))
		}
	})
	return out, err
}

func (a *schedulerService) GetJob(ctx context.Context, req *clusterpb.GetJobRequest) (*clusterpb.GetJobResponse, error) {
	out := &clusterpb.GetJobResponse{}
	err := a.s.read(ctx, func(s *cluster.State) {
		if j := s.Job(cluster.JobID(req.GetId())); j != nil {
			out.Job = wire.FromJob(j)
		}
	})
	if err == nil && out.Job == nil {
		err = status.Error(codes.NotFound, cluster.ErrNoSuchJob.Error())
	}
	return out, err
}

func (a *schedulerService) ListWorkers(ctx context.Context, _ *clusterpb.ListWorkersRequest) (*clusterpb.ListWorkersResponse, error) {
	out := &clusterpb.ListWorkersResponse{}
	err := a.s.read(ctx, func(s *cluster.State) {
		for _, w := range s.Workers() {
			out.Workers = append(out.Workers, wire.FromWorker(w))
		}
	})
	return out, err
}
