// Package server exposes a running node over gRPC: protocol traffic from peers
// and the control API for tools.
package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sync"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/transport"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

// Digest is the state machine of this milestone. It keeps only a hash chained
// over all commands, which is enough to see whether replicas applied the same
// commands in the same order. The scheduler's state will replace it.
type Digest struct {
	mu       sync.Mutex
	commands uint64
	sum      [sha256.Size]byte
}

// Apply implements node.StateMachine.
func (d *Digest) Apply(e raft.Entry) any {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.commands++
	d.sum = sha256.Sum256(append(d.sum[:], e.Data...))
	return nil
}

// Snapshot returns the number of commands applied and their digest.
func (d *Digest) Snapshot() (commands uint64, digest string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.commands, hex.EncodeToString(d.sum[:])
}

type control struct {
	raftpb.UnimplementedControlServer
	node   *node.Node
	digest *Digest
}

// New returns a gRPC server for n. The caller serves and stops it.
func New(n *node.Node, d *Digest) *grpc.Server {
	s := grpc.NewServer(transport.ServerOptions()...)
	transport.Register(s, n)
	raftpb.RegisterControlServer(s, &control{node: n, digest: d})
	return s
}

func (c *control) Propose(ctx context.Context, req *raftpb.ProposeRequest) (*raftpb.ProposeResponse, error) {
	res, err := c.node.Propose(ctx, req.GetCommand())
	switch {
	case err == nil:
		return &raftpb.ProposeResponse{Id: &raftpb.EntryID{Index: uint64(res.ID.Index), Term: uint64(res.ID.Term)}}, nil
	case errors.Is(err, raft.ErrNotLeader):
		return nil, status.Error(codes.FailedPrecondition, err.Error())
	case errors.Is(err, node.ErrSuperseded):
		return nil, status.Error(codes.Aborted, err.Error())
	case errors.Is(err, node.ErrCommandTooLarge):
		return nil, status.Error(codes.InvalidArgument, err.Error())
	case errors.Is(err, context.DeadlineExceeded):
		return nil, status.Error(codes.DeadlineExceeded, err.Error())
	case errors.Is(err, context.Canceled):
		return nil, status.Error(codes.Canceled, err.Error())
	default:
		return nil, status.Error(codes.Unavailable, err.Error())
	}
}

func (c *control) Status(context.Context, *raftpb.StatusRequest) (*raftpb.StatusResponse, error) {
	st := c.node.Status()
	commands, digest := c.digest.Snapshot()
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
	}, nil
}
