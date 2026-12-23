package node

import (
	"math/rand/v2"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

func testRaftConfig(peers ...raft.NodeID) raft.Config {
	return raft.Config{
		ID: 1, Peers: peers, ElectionTicks: 10, HeartbeatTicks: 2, MaxEntriesPerMessage: 8,
		Rand: rand.New(rand.NewPCG(1, 1)),
	}
}
