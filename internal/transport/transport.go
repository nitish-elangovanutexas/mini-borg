// Package transport carries Raft messages between processes over gRPC.
//
// Delivery is best effort, which is all Raft needs. Each node keeps one
// outgoing stream per peer. If a peer is slow or gone, messages to it are
// dropped rather than queued without bound; Raft sends fresher ones anyway.
//
// Connections are neither encrypted nor authenticated, so a cluster must run on
// a trusted network.
package transport

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

const (
	queueLength = 256

	// maxMessageSize must admit a whole snapshot, which is sent as one message.
	maxMessageSize = 256 << 20

	// gRPC's default reconnect backoff grows to two minutes, which would keep a
	// restarted node out of the cluster for that long.
	maxReconnectDelay = 500 * time.Millisecond

	// Keepalive pings notice a peer that vanished without closing its
	// connection. gRPC does not allow clients to ping more often than this.
	keepaliveTime    = 10 * time.Second
	keepaliveTimeout = 3 * time.Second
)

// Transport sends messages to peers. It implements node.Transport.
type Transport struct {
	peers  map[raft.NodeID]*peer
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

type peer struct {
	conn  *grpc.ClientConn
	queue chan raft.Message
}

// New creates a transport for node self. addrs maps every member to its address.
// Connections are opened in the background and reopened when they fail.
func New(self raft.NodeID, addrs map[raft.NodeID]string) (*Transport, error) {
	ctx, cancel := context.WithCancel(context.Background())
	t := &Transport{peers: map[raft.NodeID]*peer{}, cancel: cancel}
	for id, addr := range addrs {
		if id == self {
			continue
		}
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 50 * time.Millisecond, Multiplier: 1.6, Jitter: 0.2, MaxDelay: maxReconnectDelay},
				MinConnectTimeout: time.Second,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: keepaliveTime, Timeout: keepaliveTimeout}),
		)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("transport: peer %d at %q: %w", id, addr, err), t.Close())
		}
		p := &peer{conn: conn, queue: make(chan raft.Message, queueLength)}
		t.peers[id] = p
		t.wg.Go(func() { p.run(ctx) })
	}
	return t, nil
}

// Send queues a message, or drops it if the peer's queue is full. It never blocks.
func (t *Transport) Send(m raft.Message) {
	p, ok := t.peers[m.To]
	if !ok {
		return
	}
	select {
	case p.queue <- m:
	default:
	}
}

// Close drops queued messages and closes all connections.
func (t *Transport) Close() error {
	t.cancel()
	t.wg.Wait()
	var errs []error
	for _, p := range t.peers {
		errs = append(errs, p.conn.Close())
	}
	return errors.Join(errs...)
}

// run sends queued messages until ctx ends. A message whose stream cannot be
// opened or has broken is lost. While the peer is unreachable, opening a stream
// fails at once, so the queue drains instead of filling with stale messages.
func (p *peer) run(ctx context.Context) {
	client := raftpb.NewRaftTransportClient(p.conn)
	var stream grpc.ClientStreamingClient[raftpb.Message, raftpb.StreamSummary]
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-p.queue:
			if stream == nil {
				s, err := client.Stream(ctx)
				if err != nil {
					continue
				}
				stream = s
			}
			if err := stream.Send(toProto(m)); err != nil {
				stream = nil
			}
		}
	}
}

// Receiver accepts messages from peers. node.Node implements it.
type Receiver interface {
	Step(ctx context.Context, m raft.Message) error
}

type service struct {
	raftpb.UnimplementedRaftTransportServer
	receiver Receiver
}

// Register adds the receiving side of the transport to a gRPC server, which must
// have been created with ServerOptions.
func Register(s *grpc.Server, r Receiver) {
	raftpb.RegisterRaftTransportServer(s, &service{receiver: r})
}

// ServerOptions returns the options that a server needs to accept this
// package's connections. By default gRPC servers disconnect clients that send
// keepalive pings as often as Transport does.
func ServerOptions() []grpc.ServerOption {
	return []grpc.ServerOption{
		grpc.MaxRecvMsgSize(maxMessageSize),
		grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: keepaliveTime / 2, PermitWithoutStream: true}),
	}
}

func (s *service) Stream(stream grpc.ClientStreamingServer[raftpb.Message, raftpb.StreamSummary]) error {
	for {
		p, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return stream.SendAndClose(&raftpb.StreamSummary{})
		}
		if err != nil {
			return err
		}
		m, err := fromProto(p)
		if err != nil {
			return status.Error(codes.InvalidArgument, err.Error())
		}
		if err := s.receiver.Step(stream.Context(), m); err != nil {
			return status.Error(codes.Unavailable, err.Error())
		}
	}
}
