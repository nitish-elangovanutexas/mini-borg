// Package client talks to a cluster's control API. The tools in cmd use it.
package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

const pollInterval = 10 * time.Millisecond

// ParsePeers parses "1=host:port,2=host:port".
func ParsePeers(s string) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	for part := range strings.SplitSeq(s, ",") {
		id, addr, ok := strings.Cut(part, "=")
		n, err := strconv.ParseUint(id, 10, 64)
		if !ok || err != nil || n == 0 || addr == "" {
			return nil, fmt.Errorf("bad peer %q, want id=host:port with a positive id", part)
		}
		if _, dup := peers[raft.NodeID(n)]; dup {
			return nil, fmt.Errorf("peer %d is listed twice", n)
		}
		peers[raft.NodeID(n)] = addr
	}
	return peers, nil
}

// Client holds a connection to every member.
type Client struct {
	ids   []raft.NodeID
	conns map[raft.NodeID]*grpc.ClientConn
}

// New creates a client. Connections are opened on first use.
func New(peers map[raft.NodeID]string) (*Client, error) {
	c := &Client{ids: slices.Sorted(maps.Keys(peers)), conns: map[raft.NodeID]*grpc.ClientConn{}}
	for id, addr := range peers {
		conn, err := grpc.NewClient(addr,
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoff.Config{BaseDelay: 20 * time.Millisecond, Multiplier: 1.5, Jitter: 0.2, MaxDelay: 200 * time.Millisecond},
				MinConnectTimeout: time.Second,
			}))
		if err != nil {
			return nil, errors.Join(err, c.Close())
		}
		c.conns[id] = conn
	}
	return c, nil
}

// Close closes all connections.
func (c *Client) Close() error {
	var errs []error
	for _, conn := range c.conns {
		errs = append(errs, conn.Close())
	}
	return errors.Join(errs...)
}

// IDs returns all members in order.
func (c *Client) IDs() []raft.NodeID { return c.ids }

// Status asks one node for its status.
func (c *Client) Status(ctx context.Context, id raft.NodeID) (*raftpb.StatusResponse, error) {
	return raftpb.NewControlClient(c.conns[id]).Status(ctx, &raftpb.StatusRequest{})
}

// StatusAll asks every node at once. Unreachable nodes are missing from the result.
func (c *Client) StatusAll(ctx context.Context) []*raftpb.StatusResponse {
	ctx, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
	defer cancel()
	var (
		mu  sync.Mutex
		wg  sync.WaitGroup
		out []*raftpb.StatusResponse
	)
	for _, id := range c.ids {
		wg.Go(func() {
			if st, err := c.Status(ctx, id); err == nil {
				mu.Lock()
				defer mu.Unlock()
				out = append(out, st)
			}
		})
	}
	wg.Wait()
	slices.SortFunc(out, func(a, b *raftpb.StatusResponse) int { return cmp.Compare(a.Id, b.Id) })
	return out
}

// Leader waits until some node says it leads, preferring the highest term in
// case an old leader has not noticed its replacement.
func (c *Client) Leader(ctx context.Context) (raft.NodeID, error) {
	for {
		var best *raftpb.StatusResponse
		for _, st := range c.StatusAll(ctx) {
			if st.Role == raft.Leader.String() && (best == nil || st.Term > best.Term) {
				best = st
			}
		}
		if best != nil {
			return raft.NodeID(best.Id), nil
		}
		if err := sleep(ctx); err != nil {
			return raft.None, fmt.Errorf("no leader: %w", err)
		}
	}
}

// ProposeTo sends a command to one node, without retrying.
func (c *Client) ProposeTo(ctx context.Context, id raft.NodeID, command []byte) (raft.EntryID, error) {
	res, err := raftpb.NewControlClient(c.conns[id]).Propose(ctx, &raftpb.ProposeRequest{Command: command})
	if err != nil {
		return raft.EntryID{}, err
	}
	return raft.EntryID{Index: raft.Index(res.Id.GetIndex()), Term: raft.Term(res.Id.GetTerm())}, nil
}

// Propose finds the leader and replicates a command. It retries only when the
// command certainly had no effect. After any other error the command may or may
// not have been applied, and repeating it could apply it twice.
func (c *Client) Propose(ctx context.Context, command []byte) (raft.EntryID, error) {
	for {
		leader, err := c.Leader(ctx)
		if err != nil {
			return raft.EntryID{}, err
		}
		id, err := c.ProposeTo(ctx, leader, command)
		if code := status.Code(err); code != codes.FailedPrecondition && code != codes.Aborted {
			return id, err
		}
		if err := sleep(ctx); err != nil {
			return raft.EntryID{}, err
		}
	}
}

// Converged waits until every member is up, has applied its whole log, and
// agrees with the others on the result.
func (c *Client) Converged(ctx context.Context) ([]*raftpb.StatusResponse, error) {
	for {
		all := c.StatusAll(ctx)
		same := len(all) == len(c.ids)
		for _, st := range all {
			same = same && st.Applied == st.LastIndex && st.Applied == all[0].Applied &&
				st.Digest == all[0].Digest && st.Leader != 0 && st.Leader == all[0].Leader
		}
		if same {
			return all, nil
		}
		if err := sleep(ctx); err != nil {
			return all, fmt.Errorf("not converged: %w", err)
		}
	}
}

func sleep(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(pollInterval):
		return nil
	}
}
