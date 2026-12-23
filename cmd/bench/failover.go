package main

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

// failover kills the leader again and again, and measures the time until
//
//   - some survivor reports that it leads a newer term, and
//   - a client's write is committed, as observed by a client that keeps trying
//     every survivor.
//
// The second number is what users notice. The killed node is then restarted, and
// the next trial begins once all nodes agree again.
func failover(c *testbed, trials int) error {
	var elected, written []time.Duration
	for i := range trials {
		e, w, err := killLeader(c)
		if err != nil {
			return fmt.Errorf("trial %d: %w", i+1, err)
		}
		elected, written = append(elected, e), append(written, w)
	}
	printHeader(fmt.Sprintf("%d nodes, %d leader kills: ms after SIGKILL", len(c.client.IDs()), trials))
	printRow("new leader visible", elected)
	printRow("first write committed", written)
	return nil
}

// killLeader is one trial.
func killLeader(c *testbed) (elected, written time.Duration, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), trialTimeout)
	defer cancel()
	if _, err := c.client.BarrierOnLeader(ctx); err != nil {
		return 0, 0, err
	}
	if _, err := c.client.Converged(ctx); err != nil {
		return 0, 0, err
	}
	// Do not kill in step with the heartbeats.
	time.Sleep(time.Duration(rand.Int64N(int64(200 * time.Millisecond))))

	leader, err := c.client.Leader(ctx)
	if err != nil {
		return 0, 0, err
	}
	before, err := c.client.Status(ctx, leader)
	if err != nil {
		return 0, 0, err
	}

	var survivors []raft.NodeID
	for _, id := range c.client.IDs() {
		if id != leader {
			survivors = append(survivors, id)
		}
	}
	begin := time.Now()
	c.kill(nodeName(leader))

	electedAt := make(chan time.Time, len(survivors))
	writtenAt := make(chan time.Time, len(survivors))
	pollCtx, stopPolling := context.WithCancel(ctx)
	defer stopPolling()
	for _, id := range survivors {
		go poll(pollCtx, electedAt, func() bool {
			st, err := c.client.Status(pollCtx, id)
			return err == nil && st.Role == raft.Leader.String() && st.Term > before.Term
		})
		go poll(pollCtx, writtenAt, func() bool {
			_, err := c.client.Barrier(pollCtx, id)
			return err == nil
		})
	}
	for elected == 0 || written == 0 {
		select {
		case t := <-electedAt:
			elected = cmp.Or(elected, t.Sub(begin))
		case t := <-writtenAt:
			written = cmp.Or(written, t.Sub(begin))
		case <-ctx.Done():
			return 0, 0, errors.New("cluster did not recover")
		}
	}
	return elected, written, c.startNode(leader)
}
