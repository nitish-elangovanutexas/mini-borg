package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"net"
	"slices"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/transport"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wal"
)

// member is a full node: WAL on disk, gRPC over loopback, real time.
type member struct {
	node    *node.Node
	storage *wal.WAL
	network *transport.Transport
	server  *grpc.Server
}

func startMember(t *testing.T, id raft.NodeID, peers map[raft.NodeID]string, dir string, l net.Listener) *member {
	t.Helper()
	if l == nil {
		var err error
		if l, err = net.Listen("tcp", peers[id]); err != nil {
			t.Fatal(err)
		}
	}
	storage, err := wal.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	network, err := transport.New(id, peers)
	if err != nil {
		t.Fatal(err)
	}
	digest := &Digest{}
	n, err := node.Start(node.Config{
		ID: id, Peers: slices.Collect(maps.Keys(peers)),
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}, storage, network, digest)
	if err != nil {
		t.Fatal(err)
	}
	m := &member{node: n, storage: storage, network: network, server: New(n, digest)}
	go func() { _ = m.server.Serve(l) }()
	return m
}

func (m *member) stop(t *testing.T) {
	t.Helper()
	m.server.Stop()
	m.node.Stop()
	if err := m.network.Close(); err != nil {
		t.Error(err)
	}
	if err := m.storage.Close(); err != nil {
		t.Error(err)
	}
}

// TestClusterSurvivesLeaderLoss exercises every production component together.
func TestClusterSurvivesLeaderLoss(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	peers := map[raft.NodeID]string{}
	listeners := map[raft.NodeID]net.Listener{}
	for id := raft.NodeID(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id], peers[id] = l, l.Addr().String()
	}
	base := t.TempDir()
	dir := func(id raft.NodeID) string { return fmt.Sprintf("%s/node%d", base, id) }
	members := map[raft.NodeID]*member{}
	for id := range peers {
		members[id] = startMember(t, id, peers, dir(id), listeners[id])
	}
	t.Cleanup(func() {
		for _, m := range members {
			m.stop(t)
		}
	})
	c, err := client.New(peers)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()

	propose := func(command string) {
		t.Helper()
		if _, err := c.Propose(ctx, []byte(command)); err != nil {
			t.Fatalf("propose %q: %v", command, err)
		}
	}
	propose("before")
	leader, err := c.Leader(ctx)
	if err != nil {
		t.Fatal(err)
	}
	follower := leader%3 + 1
	if _, err := c.ProposeTo(ctx, follower, []byte("x")); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("propose to a follower: %v, want FailedPrecondition", err)
	}

	members[leader].stop(t)
	delete(members, leader)
	propose("while the old leader is down")

	members[leader] = startMember(t, leader, peers, dir(leader), nil)
	propose("after it returned")
	all, err := c.Converged(ctx)
	if err != nil {
		t.Fatalf("%v: %v", err, all)
	}
	if got := all[0].Commands; got != 3 {
		t.Errorf("replicas applied %d commands, want 3", got)
	}
}
