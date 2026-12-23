package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/raft"
)

var (
	// ErrStopped is returned once the node has stopped.
	ErrStopped = errors.New("node: stopped")
	// ErrUnknownOutcome means the wait for a proposal ended early, or that this node
	// skipped the entry because it received a snapshot. The command may or may not
	// have taken effect or do so later.
	ErrUnknownOutcome = errors.New("node: outcome unknown")
)

// Clock is the source of time.
type Clock interface {
	NewTicker(d time.Duration) Ticker
}

// Ticker delivers ticks. Like time.Ticker it drops ticks for a slow receiver, so
// a node that stalls does not wake up to a burst of missed ticks and start an
// election before it has read its messages.
type Ticker interface {
	C() <-chan time.Time
	Stop()
}

// SystemClock is the real clock.
type SystemClock struct{}

type systemTicker struct{ *time.Ticker }

func (t systemTicker) C() <-chan time.Time { return t.Ticker.C }

// NewTicker implements Clock.
func (SystemClock) NewTicker(d time.Duration) Ticker { return systemTicker{time.NewTicker(d)} }

// DefaultSnapshotEvery is the default number of entries between snapshots.
const DefaultSnapshotEvery = 10_000

// Config configures a Node. Zero durations select the defaults.
type Config struct {
	ID    raft.NodeID
	Peers []raft.NodeID // every member, including ID

	// TickInterval is the resolution of all timeouts. Default 10ms.
	TickInterval time.Duration
	// HeartbeatInterval is how often a leader contacts its followers. Default 50ms.
	HeartbeatInterval time.Duration
	// ElectionTimeout is the minimum time without a leader before a node
	// campaigns; actual timeouts are random in [t, 2t). Default 200ms.
	ElectionTimeout time.Duration

	// Compaction defaults to a snapshot every DefaultSnapshotEvery entries that keeps
	// the latest tenth of them in memory.
	Compaction Compaction

	Clock  Clock        // default SystemClock
	Logger *slog.Logger // default slog.Default()
}

const (
	defaultTick      = 10 * time.Millisecond
	defaultHeartbeat = 50 * time.Millisecond
	defaultElection  = 200 * time.Millisecond

	maxEntriesPerMessage = 64
	// maxInputsPerFlush bounds how many queued inputs share one fsync, so that
	// a flood of input cannot delay output indefinitely.
	maxInputsPerFlush = 256
)

func (c *Config) setDefaults() {
	if c.TickInterval == 0 {
		c.TickInterval = defaultTick
	}
	if c.HeartbeatInterval == 0 {
		c.HeartbeatInterval = defaultHeartbeat
	}
	if c.ElectionTimeout == 0 {
		c.ElectionTimeout = defaultElection
	}
	if c.Compaction == (Compaction{}) {
		c.Compaction = Compaction{Every: DefaultSnapshotEvery, Keep: DefaultSnapshotEvery / 10}
	}
	if c.Clock == nil {
		c.Clock = SystemClock{}
	}
	if c.Logger == nil {
		c.Logger = slog.Default()
	}
}

// Node runs a Replica on its own goroutine. Its methods are safe for concurrent
// use.
type Node struct {
	replica *Replica
	log     *slog.Logger
	inputs  chan func(*Replica)
	status  atomic.Pointer[raft.Status]

	stopOnce sync.Once
	stop     chan struct{}
	done     chan struct{}
	err      error // why the loop ended; readable once done is closed
}

// Start restores a node from storage and runs it until Stop is called or
// storage fails. The caller keeps ownership of storage and may close it after
// Done is closed.
func Start(cfg Config, storage Storage, transport Transport, sm StateMachine) (*Node, error) {
	cfg.setDefaults()
	replica, err := NewReplica(raft.Config{
		ID:                   cfg.ID,
		Peers:                cfg.Peers,
		ElectionTicks:        int(cfg.ElectionTimeout / cfg.TickInterval),
		HeartbeatTicks:       int(cfg.HeartbeatInterval / cfg.TickInterval),
		MaxEntriesPerMessage: maxEntriesPerMessage,
		Rand:                 rand.New(rand.NewPCG(rand.Uint64(), rand.Uint64())),
	}, cfg.Compaction, storage, transport, sm)
	if err != nil {
		return nil, err
	}
	n := &Node{
		replica: replica,
		log:     cfg.Logger.With("node", cfg.ID),
		inputs:  make(chan func(*Replica), maxInputsPerFlush),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}
	st := replica.Status()
	n.status.Store(&st)
	go n.run(cfg.Clock.NewTicker(cfg.TickInterval))
	return n, nil
}

func (n *Node) run(ticker Ticker) {
	defer close(n.done)
	defer ticker.Stop()
	for {
		select {
		case <-n.stop:
			return
		case <-ticker.C():
			n.replica.Tick()
		case input := <-n.inputs:
			input(n.replica)
		}
		n.drainInputs()
		if err := n.replica.Flush(); err != nil {
			n.log.Error("node failed", "err", err)
			n.err = err
			return
		}
		n.publishStatus()
	}
}

// drainInputs handles inputs that are already queued, so that they share the
// next Flush and therefore one fsync.
func (n *Node) drainInputs() {
	for range maxInputsPerFlush {
		select {
		case input := <-n.inputs:
			input(n.replica)
		default:
			return
		}
	}
}

func (n *Node) publishStatus() {
	old, st := n.status.Load(), n.replica.Status()
	n.status.Store(&st)
	if old.Role != st.Role || old.Term != st.Term || old.Leader != st.Leader {
		n.log.Info("state changed", "role", st.Role, "term", st.Term, "leader", st.Leader)
	}
}

func (n *Node) enqueue(ctx context.Context, input func(*Replica)) error {
	select {
	case n.inputs <- input:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.done:
		return ErrStopped
	}
}

// Step delivers a message from a peer. It blocks while the node is overloaded.
func (n *Node) Step(ctx context.Context, m raft.Message) error {
	return n.enqueue(ctx, func(r *Replica) { r.Step(m) })
}

// Propose replicates a command and waits until this node has applied it. If the
// error is ErrUnknownOutcome or ErrStopped, the command may still take effect.
// Any other error means that it never will.
func (n *Node) Propose(ctx context.Context, data []byte) (Result, error) {
	result := make(chan Result, 1)
	err := n.enqueue(ctx, func(r *Replica) {
		if err := r.Propose(data, func(res Result) { result <- res }); err != nil {
			result <- Result{Err: err}
		}
	})
	if err != nil {
		return Result{}, err
	}
	select {
	case res := <-result:
		return res, res.Err
	case <-ctx.Done():
		return Result{}, fmt.Errorf("%w: %w", ErrUnknownOutcome, ctx.Err())
	case <-n.done:
		return Result{}, ErrStopped
	}
}

// Status returns the state as of the last completed flush. It never blocks.
func (n *Node) Status() raft.Status { return *n.status.Load() }

// Stop ends the node and waits for its goroutine. It is idempotent.
func (n *Node) Stop() {
	n.stopOnce.Do(func() { close(n.stop) })
	<-n.done
}

// Done is closed when the node has stopped for any reason.
func (n *Node) Done() <-chan struct{} { return n.done }

// Err returns the failure that stopped the node, or nil after a normal Stop. It
// must be called only after Done is closed.
func (n *Node) Err() error { return n.err }
