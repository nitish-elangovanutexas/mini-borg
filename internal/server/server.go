// Package server exposes a control plane node over gRPC: protocol traffic from
// peers, the scheduler API for users and workers, and a control API for tools. It
// also runs the controller while its node leads.
package server

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/controller"
	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/transport"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

// proposalTimeout bounds how long the controller waits for one of its own
// commands before it considers proposing it again.
const proposalTimeout = 5 * time.Second

// Server is the network side of one node.
type Server struct {
	node    *node.Node
	machine *cluster.Machine
	grpc    *grpc.Server

	mu         sync.Mutex // guards controller
	controller *controller.Controller

	wake   chan struct{} // asks for a controller step
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New creates a server for n, whose state machine must be m. A zero worker timeout
// selects the default.
func New(n *node.Node, m *cluster.Machine, workerTimeout time.Duration) *Server {
	s := &Server{
		node:    n,
		machine: m,
		grpc:    grpc.NewServer(transport.ServerOptions()...),
		wake:    make(chan struct{}, 1),
	}
	s.ctx, s.cancel = context.WithCancel(context.Background())
	s.controller = controller.New(m, workerTimeout, s.propose)
	transport.Register(s.grpc, n)
	raftpb.RegisterControlServer(s.grpc, &controlService{s: s})
	clusterpb.RegisterSchedulerServer(s.grpc, &schedulerService{s: s})
	clusterpb.RegisterWorkerGatewayServer(s.grpc, &workerService{s: s})
	s.wg.Go(s.runController)
	return s
}

// Serve accepts connections until Stop is called.
func (s *Server) Serve(l net.Listener) error { return s.grpc.Serve(l) }

// Stop closes all connections and waits for the server's goroutines.
func (s *Server) Stop() {
	s.cancel()
	s.grpc.Stop()
	s.wg.Wait()
}

func (s *Server) runController() {
	ticker := time.NewTicker(controller.StepInterval)
	defer ticker.Stop()
	for {
		changed := s.machine.Changed() // before Step reads the state
		s.mu.Lock()
		s.controller.Step(time.Now(), s.node.Status())
		s.mu.Unlock()
		select {
		case <-changed:
		case <-s.wake:
		case <-ticker.C:
		case <-s.ctx.Done():
			return
		}
	}
}

// propose implements controller.Propose. It is called with mu held.
func (s *Server) propose(c cluster.Command, done func()) {
	s.wg.Go(func() {
		ctx, cancel := context.WithTimeout(s.ctx, proposalTimeout)
		defer cancel()
		// The outcome does not matter: the controller compares the state with what
		// it wants and proposes again if something is missing.
		_, _ = s.node.Propose(ctx, c.Encode())
		s.mu.Lock()
		done()
		s.mu.Unlock()
		select {
		case s.wake <- struct{}{}:
		default:
		}
	})
}

// replicate runs a command through the log. Errors carry the codes that the API
// promises.
func (s *Server) replicate(ctx context.Context, c cluster.Command) (node.Result, error) {
	res, err := s.node.Propose(ctx, c.Encode())
	code := codes.Unavailable
	switch {
	case err == nil:
		return res, nil
	case errors.Is(err, raft.ErrNotLeader):
		code = codes.FailedPrecondition
	case errors.Is(err, node.ErrSuperseded):
		code = codes.Aborted
	case errors.Is(err, node.ErrCommandTooLarge):
		code = codes.InvalidArgument
	case errors.Is(err, context.DeadlineExceeded):
		code = codes.DeadlineExceeded
	case errors.Is(err, context.Canceled):
		code = codes.Canceled
	}
	return res, status.Error(code, err.Error())
}

// commit is replicate for commands whose answer matters.
func (s *Server) commit(ctx context.Context, c cluster.Command) (cluster.Result, error) {
	res, err := s.replicate(ctx, c)
	if err != nil {
		return cluster.Result{}, err
	}
	out := res.Value.(cluster.Result)
	switch out.Err {
	case "":
		return out, nil
	case cluster.ErrNoSuchJob:
		return out, status.Error(codes.NotFound, out.Err.Error())
	case cluster.ErrSessionExpired, cluster.ErrOutOfOrder:
		return out, status.Error(codes.DataLoss, out.Err.Error())
	default:
		return out, status.Error(codes.InvalidArgument, out.Err.Error())
	}
}

// read runs f on a state that contains everything acknowledged before the call.
// Committing a barrier proves that no newer leader exists that knows more.
func (s *Server) read(ctx context.Context, f func(*cluster.State)) error {
	if _, err := s.commit(ctx, cluster.Command{}); err != nil {
		return err
	}
	s.machine.Read(f)
	return nil
}

type controlService struct {
	raftpb.UnimplementedControlServer
	s *Server
}

func (c *controlService) Barrier(ctx context.Context, _ *raftpb.BarrierRequest) (*raftpb.BarrierResponse, error) {
	res, err := c.s.replicate(ctx, cluster.Command{})
	if err != nil {
		return nil, err
	}
	return &raftpb.BarrierResponse{Id: &raftpb.EntryID{Index: uint64(res.ID.Index), Term: uint64(res.ID.Term)}}, nil
}

func (c *controlService) Status(context.Context, *raftpb.StatusRequest) (*raftpb.StatusResponse, error) {
	st := c.s.node.Status()
	commands, digest := c.s.machine.Digest()
	return &raftpb.StatusResponse{
		Id:        uint64(st.ID),
		Term:      uint64(st.Term),
		Role:      st.Role.String(),
		Leader:    uint64(st.Leader),
		LastIndex: uint64(st.LastIndex),
		Commit:    uint64(st.Commit),
		Applied:   uint64(st.Applied),
		Commands:  commands,
		Digest:    digest,
		Snapshot:  uint64(st.Snapshot.Index),
	}, nil
}
