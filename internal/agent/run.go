package agent

import (
	"context"
	"log/slog"
	"reflect"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
)

// DefaultHeartbeat is how often a worker reports when nothing changes. It must be
// well below the control plane's worker timeout.
const DefaultHeartbeat = 500 * time.Millisecond

// ControlPlane is how the agent reaches the leader. client.Client implements it.
type ControlPlane interface {
	// Register announces the worker and returns its new incarnation.
	Register(ctx context.Context, r cluster.Registration) (uint64, error)
	// Connect opens a stream to the current leader.
	Connect(ctx context.Context) (Stream, error)
}

// Stream carries reports to one node and its answers back.
type Stream interface {
	Send(r cluster.WorkerReport) error
	Recv() (cluster.Assignments, error)
}

// Ended is the end of an execution.
type Ended struct {
	Key  Key
	Exit cluster.Exit
}

// Config configures Run.
type Config struct {
	Worker    cluster.Registration
	Heartbeat time.Duration // default DefaultHeartbeat
	Logger    *slog.Logger  // default slog.Default()
	// Clock must be the clock by which the runtime enforces deadlines. It may be left
	// out if Worker.Watchdog is not set.
	Clock func() time.Duration
}

// Run drives an agent until ctx ends, then stops all processes. ended delivers
// what the runtime has to report.
func Run(ctx context.Context, cfg Config, cp ControlPlane, runtime Runtime, ended <-chan Ended) {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = DefaultHeartbeat
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Clock == nil {
		if cfg.Worker.Watchdog {
			panic("agent: a worker with a watchdog needs a clock")
		}
		begin := time.Now()
		cfg.Clock = func() time.Duration { return time.Since(begin) }
	}
	d := &driver{
		cfg:        cfg,
		log:        cfg.Logger.With("worker", cfg.Worker.Worker),
		cp:         cp,
		agent:      New(cfg.Worker.Worker, runtime),
		registered: make(chan uint64),
		events:     make(chan event),
	}
	d.run(ctx, ended)
}

type driver struct {
	cfg   Config
	log   *slog.Logger
	cp    ControlPlane
	agent *Agent

	registering bool
	registered  chan uint64 // 0 after a failure
	conn        *connection // nil while there is none
	events      chan event
}

// connection is one stream with the goroutines that serve it.
type connection struct {
	cancel context.CancelFunc
	// out holds the latest report that was not sent yet. Reports are complete, so
	// a newer one replaces it, and a stuck node cannot block the agent.
	out   chan cluster.WorkerReport
	heard time.Time // the latest answer, or the start of the attempt
}

type event struct {
	conn        *connection
	assignments cluster.Assignments
	err         error
}

func (d *driver) run(ctx context.Context, ended <-chan Ended) {
	ticker := time.NewTicker(d.cfg.Heartbeat)
	defer ticker.Stop()
	for {
		if d.agent.NeedsRegistration() && !d.registering {
			d.register(ctx)
		}
		if d.agent.Incarnation() != 0 && d.conn == nil {
			d.connect(ctx)
		}
		select {
		case <-ctx.Done():
			d.disconnect()
			d.agent.fence()
			for !d.agent.NeedsRegistration() {
				e := <-ended
				d.agent.Exited(e.Key, e.Exit)
			}
			return
		case id := <-d.registered:
			d.registering = false
			if id != 0 {
				d.agent.Registered(id)
				d.log.Info("registered", "incarnation", id)
			}
		case e := <-ended:
			d.agent.Exited(e.Key, e.Exit)
			d.report()
		case <-ticker.C:
			// A node that stopped answering may keep its connection open.
			if d.conn != nil && time.Since(d.conn.heard) > 4*d.cfg.Heartbeat {
				d.log.Warn("control plane does not answer, reconnecting")
				d.disconnect()
				continue
			}
			d.report()
		case e := <-d.events:
			if e.conn != d.conn {
				continue
			}
			if e.err != nil {
				d.log.Info("lost connection to control plane", "err", e.err)
				d.disconnect()
				continue
			}
			d.conn.heard = time.Now()
			d.handle(e.assignments)
		}
	}
}

func (d *driver) handle(as cluster.Assignments) {
	waited := d.agent.Waiting()
	before, _ := d.agent.Report(0)
	d.agent.Handle(d.cfg.Clock(), as)
	after, ok := d.agent.Report(0)
	if !ok && before.Incarnation != 0 {
		d.log.Warn("declared lost by the control plane, stopping all tasks", "incarnation", before.Incarnation)
	}
	if !reflect.DeepEqual(before, after) || d.agent.Waiting() && !waited {
		d.report() // without waiting for the next heartbeat
	}
}

// report queues the current state for the control plane.
func (d *driver) report() {
	r, ok := d.agent.Report(d.cfg.Clock())
	if !ok || d.conn == nil {
		return
	}
	select {
	case <-d.conn.out:
	default:
	}
	d.conn.out <- r // has room, since only this goroutine fills it
}

func (d *driver) register(ctx context.Context) {
	d.registering = true
	r := d.cfg.Worker
	r.Previous = d.agent.Previous()
	go func() {
		id, err := d.cp.Register(ctx, r)
		if err != nil && ctx.Err() == nil {
			d.log.Error("cannot register", "err", err)
			pause(ctx, d.cfg.Heartbeat)
		}
		select {
		case d.registered <- id:
		case <-ctx.Done():
		}
	}()
}

func (d *driver) connect(ctx context.Context) {
	ctx, cancel := context.WithCancel(ctx)
	c := &connection{cancel: cancel, out: make(chan cluster.WorkerReport, 1), heard: time.Now()}
	d.conn = c
	d.report()
	emit := func(e event) {
		e.conn = c
		select {
		case d.events <- e:
		case <-ctx.Done():
		}
	}
	go func() {
		stream, err := d.cp.Connect(ctx)
		if err != nil {
			pause(ctx, d.cfg.Heartbeat/10)
			emit(event{err: err})
			return
		}
		go func() {
			for {
				select {
				case r := <-c.out:
					if stream.Send(r) != nil {
						return // Recv reports the reason
					}
				case <-ctx.Done():
					return
				}
			}
		}()
		for {
			as, err := stream.Recv()
			if err != nil {
				pause(ctx, d.cfg.Heartbeat/10)
				emit(event{err: err})
				return
			}
			emit(event{assignments: as})
		}
	}()
}

func (d *driver) disconnect() {
	if d.conn != nil {
		d.conn.cancel()
		d.conn = nil
	}
}

func pause(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
