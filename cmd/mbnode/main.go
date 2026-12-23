// Command mbnode runs one node of the control plane.
package main

import (
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/client"
	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/internal/controller"
	"github.com/nitish-elangovanutexas/mini-borg/internal/node"
	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
	"github.com/nitish-elangovanutexas/mini-borg/internal/server"
	"github.com/nitish-elangovanutexas/mini-borg/internal/transport"
	"github.com/nitish-elangovanutexas/mini-borg/internal/wal"
)

func main() {
	id := flag.Uint64("id", 0, "ID of this node; must appear in -peers")
	peers := flag.String("peers", "", "all members, as 1=host:port,2=host:port,...")
	data := flag.String("data", "", "directory for the write-ahead log")
	workerTimeout := flag.Duration("worker-timeout", controller.DefaultWorkerTimeout, "silence after which a worker's tasks are given to others")
	snapshotEvery := flag.Int("snapshot-every", node.DefaultSnapshotEvery, "log entries after which they are replaced by a snapshot")
	flag.Parse()
	if err := run(raft.NodeID(*id), *peers, *data, *workerTimeout, *snapshotEvery); err != nil {
		slog.Error("exiting", "err", err)
		os.Exit(1)
	}
}

func run(id raft.NodeID, peerList, data string, workerTimeout time.Duration, snapshotEvery int) (err error) {
	peers, err := client.ParsePeers(peerList)
	if err != nil {
		return err
	}
	if workerTimeout <= 0 {
		return errors.New("-worker-timeout must be positive")
	}
	if snapshotEvery <= 0 {
		return errors.New("-snapshot-every must be positive")
	}
	if data == "" {
		return errors.New("-data is required")
	}
	addr, ok := peers[id]
	if !ok {
		return fmt.Errorf("-id %d is not in -peers", id)
	}
	// Listen first: a second process for the same node should fail before it
	// touches anything.
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	storage, err := wal.Open(data)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, storage.Close()) }()

	network, err := transport.New(id, peers)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, network.Close()) }()

	machine := cluster.NewMachine()
	n, err := node.Start(node.Config{
		ID: id, Peers: slices.Collect(maps.Keys(peers)),
		Compaction: node.Compaction{Every: snapshotEvery, Keep: snapshotEvery / 10},
	}, storage, network, machine)
	if err != nil {
		return err
	}
	defer n.Stop()

	st := n.Status()
	slog.Info("started", "node", id, "addr", addr, "term", st.Term, "last_index", st.LastIndex)

	srv := server.New(n, machine, workerTimeout)
	defer srv.Stop()
	served := make(chan error, 1)
	go func() { served <- srv.Serve(listener) }()

	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	select {
	case s := <-signals:
		slog.Info("stopping", "node", id, "signal", s.String())
		return nil
	case <-n.Done():
		return n.Err()
	case err := <-served:
		return err
	}
}
