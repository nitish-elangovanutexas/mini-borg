// Command bench measures a real cluster of mbnode processes on this machine.
//
//	bench failover     time until writes succeed again after the leader is killed
//	bench recovery     time until tasks run again after their worker is killed
//	bench throughput   jobs placed per second
//
// All processes share one disk and the loopback network, so the results describe
// this machine and not a deployment.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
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
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "bench:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: bench failover|recovery|throughput [flags]")
	}
	f := flag.NewFlagSet(args[0], flag.ExitOnError)
	nodes := f.Int("nodes", 3, "cluster size")
	switch args[0] {
	case "failover":
		trials := f.Int("trials", 100, "number of times to kill the leader")
		_ = f.Parse(args[1:]) // exits on errors
		return withCluster(*nodes, func(c *testbed) error { return failover(c, *trials) })
	case "recovery":
		trials := f.Int("trials", 20, "number of times to kill a worker")
		timeout := f.Duration("kill-when-disconnected", 0, "use jobs with this option of mbctl submit")
		_ = f.Parse(args[1:])
		return withCluster(*nodes, func(c *testbed) error { return recovery(c, *trials, *timeout) })
	case "throughput":
		var o throughputOptions
		f.IntVar(&o.jobs, "jobs", 5000, "jobs to submit, with one task each")
		f.IntVar(&o.clients, "clients", 64, "clients that submit at the same time")
		f.IntVar(&o.workers, "workers", 100, "simulated workers")
		runs := f.Int("runs", 5, "repetitions, each with a new cluster")
		_ = f.Parse(args[1:])
		return throughput(*nodes, *runs, o)
	default:
		return fmt.Errorf("unknown benchmark %q", args[0])
	}
}

// testbed is a control plane, and possibly workers, of real processes.
type testbed struct {
	dir    string
	peers  string
	client *client.Client
	procs  map[string]*exec.Cmd
}

func withCluster(nodes int, f func(*testbed) error) (err error) {
	if nodes < 3 {
		return errors.New("need at least 3 nodes")
	}
	dir, err := os.MkdirTemp("", "mini-borg-bench-")
	if err != nil {
		return err
	}
	c := &testbed{dir: dir, procs: map[string]*exec.Cmd{}}
	defer func() {
		c.stop()
		if err != nil {
			err = fmt.Errorf("%w (logs are in %s)", err, dir)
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
	c.peers = strings.Join(list, ",")
	if c.client, err = client.New(peers); err != nil {
		return err
	}
	defer c.client.Close()
	for id := range peers {
		if err := c.startNode(id); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), trialTimeout)
	defer cancel()
	if _, err := c.client.BarrierOnLeader(ctx); err != nil {
		return err
	}
	return f(c)
}

// stop ends all processes. Workers go first and in good order, so that they end
// their tasks.
func (c *testbed) stop() {
	for name, cmd := range c.procs {
		if !strings.HasPrefix(name, "node") {
			_ = cmd.Process.Signal(os.Interrupt)
			_ = cmd.Wait()
			delete(c.procs, name)
		}
	}
	for name := range c.procs {
		c.kill(name)
	}
}

func nodeName(id raft.NodeID) string { return fmt.Sprintf("node%d", id) }

func (c *testbed) startNode(id raft.NodeID) error {
	name := nodeName(id)
	return c.start(name, "bin/mbnode", "-id", fmt.Sprint(id), "-peers", c.peers, "-data", filepath.Join(c.dir, name))
}

func (c *testbed) start(name string, command ...string) error {
	log, err := os.OpenFile(filepath.Join(c.dir, name+".log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	defer log.Close() // the child keeps its own descriptor
	cmd := exec.Command(command[0], command[1:]...)
	cmd.Stderr = log
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[name] = cmd
	return nil
}

func (c *testbed) kill(name string) {
	cmd := c.procs[name]
	delete(c.procs, name)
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

func printHeader(title string) {
	fmt.Printf("%s\n%-28s %8s %8s %8s %8s\n", title, "", "min", "p50", "p95", "max")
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
