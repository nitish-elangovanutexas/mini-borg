package server

import (
	"context"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/controller"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wire"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

// workerService is the API for worker agents.
type workerService struct {
	clusterpb.UnimplementedWorkerGatewayServer
	s *Server
}

func (g *workerService) Register(ctx context.Context, req *clusterpb.RegisterRequest) (*clusterpb.RegisterResponse, error) {
	res, err := g.s.commit(ctx, cluster.Command{Register: &cluster.Registration{
		Worker: req.GetWorker(), Capacity: wire.ToResources(req.GetCapacity()),
	}})
	if err != nil {
		return nil, err
	}
	return &clusterpb.RegisterResponse{Incarnation: res.ID}, nil
}

// Connect answers every report with the worker's assignments, and sends them again
// whenever they change. What it sends comes only from applied commands, so a
// worker never hears of a placement that a new leader might not know.
func (g *workerService) Connect(stream grpc.BidiStreamingServer[clusterpb.WorkerReport, clusterpb.Assignments]) error {
	reports := make(chan cluster.WorkerReport)
	broken := make(chan error, 1)
	go func() {
		for {
			p, err := stream.Recv()
			if err != nil {
				broken <- err
				return
			}
			select {
			case reports <- wire.ToReport(p):
			case <-stream.Context().Done():
				return
			}
		}
	}()

	var from cluster.WorkerReport // the latest report
	var sent cluster.Assignments
	var checked uint64 // AssignmentsChanged when sent was last compared
	answer := false
	// The ticker notices the loss of leadership when nothing else happens.
	ticker := time.NewTicker(controller.StepInterval)
	defer ticker.Stop()
	for {
		if g.s.node.Status().Role != raft.Leader {
			return status.Error(codes.FailedPrecondition, raft.ErrNotLeader.Error())
		}
		changed := g.s.machine.Changed() // before reading the state
		if from.Worker != "" {
			// Every command wakes every stream, but concerns few workers. Collecting
			// the assignments each time would keep the state locked for most of the
			// time in a large cluster.
			var as cluster.Assignments
			look := false
			g.s.machine.Read(func(s *cluster.State) {
				at := s.AssignmentsChanged(from.Worker)
				if look = answer || at != checked; look {
					as, checked = s.Assignments(from.Worker, from.Incarnation), at
				}
			})
			if look && (answer || !sameWork(as, sent)) {
				if err := stream.Send(wire.FromAssignments(as)); err != nil {
					return err
				}
				sent, answer = as, false
			}
		}
		select {
		case from = <-reports:
			answer = true
			g.s.mu.Lock()
			g.s.controller.Heartbeat(time.Now(), from)
			g.s.mu.Unlock()
		case <-changed:
		case <-ticker.C:
		case err := <-broken:
			return err
		case <-stream.Context().Done():
			return stream.Context().Err()
		case <-g.s.ctx.Done():
			return status.Error(codes.Unavailable, "server is stopping")
		}
	}
}

// sameWork reports whether two answers ask for the same, whatever their versions.
func sameWork(a, b cluster.Assignments) bool {
	return a.Fenced == b.Fenced && slices.EqualFunc(a.Tasks, b.Tasks, func(x, y cluster.Assignment) bool {
		return x.Task == y.Task && x.Epoch == y.Epoch && x.Stop == y.Stop
	})
}
