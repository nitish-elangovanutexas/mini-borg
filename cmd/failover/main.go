// Command failover measures how long a cluster is unavailable when its leader
// dies.
//
// It runs a real cluster of mbnode processes on this machine. In each trial it
// kills the leader with SIGKILL and measures the time until
//
//   - some survivor reports that it leads a newer term, and
//   - a client's write is committed, as observed by a client that keeps trying
//     every survivor.
//
// The second number is what users notice. The killed node is then restarted, and
// the next trial begins once all nodes agree again.
package main

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

const (
	// pollInterval bounds the measurement error of each trial from above.
	pollInterval = time.Millisecond
	trialTimeout = 30 * time.Second
)

func main() {
	bin := flag.String("bin", "bin/mbnode", "path of the mbnode binary")
	nodes := flag.Int("nodes", 3, "cluster size")
	trials := flag.Int("trials", 50, "number of times to kill the leader")
	flag.Parse()
	if err := run(*bin, *nodes, *trials); err != nil {
		fmt.Fprintln(os.Stderr, "failover:", err)
		os.Exit(1)
	}
}

type cluster struct {
	bin      string
	dir      string
	peerList string
	client   *client.Client
	procs    map[raft.NodeID]*exec.Cmd
}

func run(bin string, nodes, trials int) (err error) {
	if nodes < 3 || trials < 1 {
		return errors.New("need at least 3 nodes and 1 trial")
	}
	dir, err := os.MkdirTemp("", "mini-borg-failover-")
	if err != nil {
		return err
	}
	c := &cluster{bin: bin, dir: dir, procs: map[raft.NodeID]*exec.Cmd{}}
	defer func() {
		for id := range c.procs {
			c.kill(id)
		}
		if err != nil {
			err = fmt.Errorf("%w (node logs are in %s)", err, dir)
			return
		}
		err = os.RemoveAll(dir)
	}()

	peers, err := freeAddresses(nodes)
	if err != nil {
		return err
	}
	var list []string
	for id, addr := range peers {
		list = append(list, fmt.Sprintf("%d=%s", id, addr))
	}
	c.peerList = strings.Join(list, ",")
	if c.client, err = client.New(peers); err != nil {
		return err
	}
	defer c.client.Close()
	for id := range peers {
		if err := c.start(id); err != nil {
			return err
		}
	}

	var elected, written []time.Duration
	for i := range trials {
		e, w, err := c.trial()
		if err != nil {
			return fmt.Errorf("trial %d: %w", i+1, err)
		}
		elected, written = append(elected, e), append(written, w)
	}
	fmt.Printf("%d nodes, %d leader kills\n", nodes, trials)
	fmt.Printf("%-28s %8s %8s %8s %8s\n", "time after SIGKILL (ms)", "min", "p50", "p95", "max")
	printRow("new leader visible", elected)
	printRow("first write committed", written)
	return nil
}

func (c *cluster) trial() (elected, written time.Duration, err error) {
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
	c.kill(leader)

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
	return elected, written, c.start(leader)
}

// poll sends the time at which cond first held.
func poll(ctx context.Context, at chan<- time.Time, cond func() bool) {
	for ctx.Err() == nil {
		if cond() {
			at <- time.Now()
			return
		}
		time.Sleep(pollInterval)
	}
}

func (c *cluster) start(id raft.NodeID) error {
	name := filepath.Join(c.dir, fmt.Sprintf("node%d", id))
	log, err := os.OpenFile(name+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer log.Close() // the child keeps its own descriptor
	cmd := exec.Command(c.bin, "-id", fmt.Sprint(id), "-peers", c.peerList, "-data", name)
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[id] = cmd
	return nil
}

func (c *cluster) kill(id raft.NodeID) {
	cmd := c.procs[id]
	_ = cmd.Process.Kill()
	_ = cmd.Wait() // reports the kill signal, which is expected
}

func freeAddresses(n int) (map[raft.NodeID]string, error) {
	peers := map[raft.NodeID]string{}
	for i := range n {
		// Not 127.0.0.1, where an outgoing connection could take the port of a node
		// while it is down.
		l, err := net.Listen("tcp", "127.0.0.2:0")
		if err != nil {
			return nil, err
		}
		defer l.Close() // after all are chosen, so that they are distinct
		peers[raft.NodeID(i+1)] = l.Addr().String()
	}
	return peers, nil
}

func printRow(name string, samples []time.Duration) {
	slices.Sort(samples)
	// Nearest-rank percentile.
	percentile := func(p float64) float64 {
		rank := int(math.Ceil(p * float64(len(samples))))
		return float64(samples[max(rank, 1)-1].Microseconds()) / 1000
	}
	fmt.Printf("%-28s %8.1f %8.1f %8.1f %8.1f\n", name, percentile(0), percentile(0.5), percentile(0.95), percentile(1))
}
