// Command raftctl inspects a Raft cluster and proposes commands to it.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"text/tabwriter"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/proto/raftpb"
)

const usage = `usage: raftctl -peers 1=host:port,... [-timeout 10s] <command>

commands:
  status               print the state of every reachable node
  leader               wait for a leader and print its ID
  propose <text>...    replicate each argument as one command
  converge             wait until all nodes applied the same log, then print status
`

func main() {
	flag.Usage = func() { fmt.Fprint(os.Stderr, usage) }
	peers := flag.String("peers", "", "all members, as 1=host:port,2=host:port,...")
	timeout := flag.Duration("timeout", 10*time.Second, "time limit for the whole command")
	flag.Parse()
	if flag.NArg() == 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if err := run(ctx, *peers, flag.Arg(0), flag.Args()[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "raftctl:", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, peerList, command string, args []string) error {
	peers, err := client.ParsePeers(peerList)
	if err != nil {
		return err
	}
	c, err := client.New(peers)
	if err != nil {
		return err
	}
	defer c.Close()

	switch command {
	case "status":
		return printStatus(c, c.StatusAll(ctx))
	case "leader":
		id, err := c.Leader(ctx)
		if err != nil {
			return err
		}
		fmt.Println(id)
		return nil
	case "propose":
		for _, arg := range args {
			id, err := c.Propose(ctx, []byte(arg))
			if err != nil {
				return fmt.Errorf("propose %q: %w", arg, err)
			}
			fmt.Printf("committed %q at index %d in term %d\n", arg, id.Index, id.Term)
		}
		return nil
	case "converge":
		all, err := c.Converged(ctx)
		if printErr := printStatus(c, all); err == nil {
			err = printErr
		}
		return err
	default:
		return fmt.Errorf("unknown command %q", command)
	}
}

func printStatus(c *client.Client, all []*raftpb.StatusResponse) error {
	byID := map[uint64]*raftpb.StatusResponse{}
	for _, st := range all {
		byID[st.Id] = st
	}
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "NODE\tROLE\tTERM\tLEADER\tLAST\tCOMMIT\tAPPLIED\tCOMMANDS\tDIGEST")
	for _, id := range c.IDs() {
		st, ok := byID[uint64(id)]
		if !ok {
			fmt.Fprintf(w, "%d\tunreachable\t\t\t\t\t\t\t\n", id)
			continue
		}
		fmt.Fprintf(w, "%d\t%s\t%d\t%d\t%d\t%d\t%d\t%d\t%.12s\n",
			st.Id, st.Role, st.Term, st.Leader, st.LastIndex, st.Commit, st.Applied, st.Commands, st.Digest)
	}
	return w.Flush()
}
