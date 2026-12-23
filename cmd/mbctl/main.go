// Command mbctl submits, lists, inspects and stops jobs.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

const usage = `usage: mbctl [-peers 1=host:port,...] [-timeout 10s] <command>

commands:
  submit [flags] <program> [argument...]   run a job; "mbctl submit -h" lists the flags
  list                                     list jobs
  inspect <job>                            show a job and its tasks
  stop <job>                               stop all tasks of a job
  workers                                  list workers

-peers defaults to $MINI_BORG_PEERS.
`

func main() {
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	peers := flag.String("peers", os.Getenv("MINI_BORG_PEERS"), "control plane nodes, as 1=host:port,2=host:port,...")
	timeout := flag.Duration("timeout", 10*time.Second, "time limit for the whole command")
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	err := run(ctx, *peers, flag.Arg(0), flag.Args()[1:])
	switch {
	case errors.Is(err, flag.ErrHelp):
	case err != nil:
		fmt.Fprintln(os.Stderr, "mbctl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, peerList, command string, args []string) error {
	// Check the arguments first, so that mistakes are reported without a cluster.
	var action func(c *client.Client) error
	switch command {
	case "submit":
		spec, err := parseSpec(args)
		if err != nil {
			return err
		}
		action = func(c *client.Client) error { return submit(ctx, c, spec) }
	case "inspect", "stop":
		if len(args) != 1 {
			return fmt.Errorf("%s needs one job ID", command)
		}
		id, err := strconv.ParseUint(args[0], 10, 64)
		if err != nil || id == 0 {
			return fmt.Errorf("bad job ID %q", args[0])
		}
		if command == "stop" {
			action = func(c *client.Client) error { return stop(ctx, c, cluster.JobID(id)) }
		} else {
			action = func(c *client.Client) error { return inspect(ctx, c, cluster.JobID(id)) }
		}
	case "list":
		action = func(c *client.Client) error { return list(ctx, c) }
	case "workers":
		action = func(c *client.Client) error { return workers(ctx, c) }
	default:
		return fmt.Errorf("unknown command %q", command)
	}

	peers, err := client.ParsePeers(peerList)
	if err != nil {
		return err
	}
	c, err := client.New(peers)
	if err != nil {
		return err
	}
	defer c.Close()
	return action(c)
}

func parseSpec(args []string) (cluster.JobSpec, error) {
	f := flag.NewFlagSet("mbctl submit", flag.ContinueOnError)
	name := f.String("name", "", "name of the job (default: name of the program)")
	replicas := f.Int("replicas", 1, "number of tasks")
	cpu := f.String("cpu", "0.1", "cores per task")
	memory := f.String("memory", "64MiB", "memory per task")
	strategy := f.String("strategy", string(cluster.BestFit), "placement: best-fit or spread")
	retries := f.Int("retries", 0, "how often to run a task again after it failed")
	disconnect := f.Duration("kill-when-disconnected", 0, `if not 0, a worker that has had no contact with the control plane for this
long kills the task, and a replacement starts only when the old process must be
gone. The task then never runs twice at the same time, but it dies in outages of
the control plane too, and recovery takes longer. Below 5s, a slow leader change
can be enough to kill it (minimum 1s)`)
	if err := f.Parse(args); err != nil {
		return cluster.JobSpec{}, err
	}
	spec := cluster.JobSpec{
		Name: *name, Command: f.Args(), Replicas: *replicas,
		Strategy: cluster.Strategy(*strategy), MaxRetries: *retries,
		DisconnectTimeout: disconnect.Truncate(time.Millisecond),
	}
	if spec.Name == "" && f.NArg() > 0 {
		spec.Name = filepath.Base(f.Arg(0))
	}
	var err error
	if spec.Resources.CPUMilli, err = cluster.ParseCPU(*cpu); err != nil {
		return spec, err
	}
	if spec.Resources.MemoryBytes, err = cluster.ParseMemory(*memory); err != nil {
		return spec, err
	}
	return spec, spec.Validate()
}

func submit(ctx context.Context, c *client.Client, spec cluster.JobSpec) error {
	session, err := c.OpenSession(ctx)
	if err != nil {
		return err
	}
	id, err := session.Submit(ctx, spec)
	if err != nil {
		return err
	}
	fmt.Println(id)
	return nil
}

func stop(ctx context.Context, c *client.Client, id cluster.JobID) error {
	session, err := c.OpenSession(ctx)
	if err != nil {
		return err
	}
	return session.Stop(ctx, id)
}

func list(ctx context.Context, c *client.Client) error {
	jobs, err := c.Jobs(ctx)
	if err != nil {
		return err
	}
	return table(func(w io.Writer) {
		fmt.Fprintln(w, "JOB\tNAME\tSTATE\tRUNNING\tPENDING\tDONE\tFAILED\tCPU\tMEMORY")
		for _, j := range jobs {
			n := map[string]int{}
			for _, t := range j.Tasks {
				n[t.State]++
			}
			count := func(states ...cluster.TaskState) (sum int) {
				for _, s := range states {
					sum += n[string(s)]
				}
				return sum
			}
			fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%d\t%d\t%d\t%s\t%s\n", j.Id, j.Spec.Name, j.Summary,
				count(cluster.Running, cluster.Assigned), count(cluster.Pending, cluster.Unreachable),
				count(cluster.Succeeded, cluster.Stopped), count(cluster.Failed),
				cluster.FormatCPU(j.Spec.Resources.CpuMilli), cluster.FormatMemory(j.Spec.Resources.MemoryBytes))
		}
	})
}

func inspect(ctx context.Context, c *client.Client, id cluster.JobID) error {
	j, err := c.Job(ctx, id)
	if err != nil {
		return err
	}
	fmt.Printf("job       %d\nname      %s\nstate     %s\ncommand   %s\nper task  %s cpu, %s memory\nplacement %s, up to %d retries\n",
		j.Id, j.Spec.Name, j.Summary, strings.Join(j.Spec.Command, " "),
		cluster.FormatCPU(j.Spec.Resources.CpuMilli), cluster.FormatMemory(j.Spec.Resources.MemoryBytes),
		j.Spec.Strategy, j.Spec.MaxRetries)
	if ms := j.Spec.DisconnectTimeoutMs; ms != 0 {
		fmt.Printf("killed    after %v without contact to the control plane\n", time.Duration(ms)*time.Millisecond)
	}
	fmt.Println()
	return table(func(w io.Writer) {
		fmt.Fprintln(w, "TASK\tSTATE\tWORKER\tEPOCH\tFAILURES\tLOST\tLAST EXIT")
		for i, t := range j.Tasks {
			fmt.Fprintf(w, "%d.%d\t%s\t%s\t%d\t%d\t%d\t%s\n",
				j.Id, i, t.State, dash(t.Worker), t.Epoch, t.Failures, t.Lost, describeExit(t.LastExit))
		}
	})
}

func describeExit(e *clusterpb.Exit) string {
	switch {
	case e == nil:
		return "-"
	case e.Reason == "":
		return fmt.Sprintf("code %d", e.Code)
	case e.Code == -1:
		return e.Reason
	default:
		return fmt.Sprintf("code %d, %s", e.Code, e.Reason)
	}
}

func workers(ctx context.Context, c *client.Client) error {
	all, err := c.Workers(ctx)
	if err != nil {
		return err
	}
	return table(func(w io.Writer) {
		fmt.Fprintln(w, "WORKER\tSTATE\tTASKS\tCPU FREE\tMEMORY FREE\tINCARNATION")
		for _, x := range all {
			state := "alive"
			if !x.Alive {
				state = "lost"
			}
			fmt.Fprintf(w, "%s\t%s\t%d\t%s/%s\t%s/%s\t%d\n", x.Name, state, x.Tasks,
				cluster.FormatCPU(x.Free.CpuMilli), cluster.FormatCPU(x.Capacity.CpuMilli),
				cluster.FormatMemory(x.Free.MemoryBytes), cluster.FormatMemory(x.Capacity.MemoryBytes), x.Incarnation)
		}
	})
}

func table(f func(io.Writer)) error {
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	f(w)
	return w.Flush()
}

func dash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
