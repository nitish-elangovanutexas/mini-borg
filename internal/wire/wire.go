// Package wire converts between the scheduler's types and their protobuf form.
package wire

import (
	"math"
	"strings"
	"time"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

// clamp keeps a count that was sent by a user from wrapping around. Values out of
// range are refused by validation, but only if they still look out of range.
func clamp(n int) int32 { return int32(max(math.MinInt32, min(math.MaxInt32, n))) }

// toMilliseconds does for durations what clamp does for counts.
func toMilliseconds(n int64) time.Duration {
	const limit = math.MaxInt64 / int64(time.Millisecond)
	return time.Duration(max(-limit, min(limit, n))) * time.Millisecond
}

// FromResources converts resources to protobuf.
func FromResources(r cluster.Resources) *clusterpb.Resources {
	return &clusterpb.Resources{CpuMilli: r.CPUMilli, MemoryBytes: r.MemoryBytes}
}

// ToResources converts resources from protobuf.
func ToResources(p *clusterpb.Resources) cluster.Resources {
	return cluster.Resources{CPUMilli: p.GetCpuMilli(), MemoryBytes: p.GetMemoryBytes()}
}

// FromSpec converts a job specification to protobuf.
func FromSpec(s cluster.JobSpec) *clusterpb.JobSpec {
	return &clusterpb.JobSpec{
		Name: s.Name, Command: s.Command, Replicas: clamp(s.Replicas), Resources: FromResources(s.Resources),
		Strategy: string(s.Strategy), MaxRetries: clamp(s.MaxRetries),
		DisconnectTimeoutMs: s.DisconnectTimeout.Milliseconds(),
	}
}

// ToSpec converts a job specification from protobuf.
func ToSpec(p *clusterpb.JobSpec) cluster.JobSpec {
	return cluster.JobSpec{
		Name: p.GetName(), Command: p.GetCommand(), Replicas: int(p.GetReplicas()), Resources: ToResources(p.GetResources()),
		Strategy: cluster.Strategy(p.GetStrategy()), MaxRetries: int(p.GetMaxRetries()),
		DisconnectTimeout: toMilliseconds(p.GetDisconnectTimeoutMs()),
	}
}

func fromExit(e *cluster.Exit) *clusterpb.Exit {
	if e == nil {
		return nil
	}
	// The reason may quote a command, and protobuf refuses invalid UTF-8.
	return &clusterpb.Exit{Code: clamp(e.Code), Reason: strings.ToValidUTF8(e.Reason, "?"), Disconnected: e.Disconnected}
}

func toExit(p *clusterpb.Exit) *cluster.Exit {
	if p == nil {
		return nil
	}
	reason := p.GetReason()
	if len(reason) > cluster.MaxReasonBytes {
		reason = strings.ToValidUTF8(reason[:cluster.MaxReasonBytes], "")
	}
	return &cluster.Exit{Code: int(p.GetCode()), Reason: reason, Disconnected: p.GetDisconnected()}
}

// FromJob converts a job to protobuf. The result shares no memory with j.
func FromJob(j *cluster.Job) *clusterpb.Job {
	p := &clusterpb.Job{Id: uint64(j.ID), Spec: FromSpec(j.Spec), Summary: j.Summary()}
	for _, t := range j.Tasks {
		p.Tasks = append(p.Tasks, &clusterpb.Task{
			State: string(t.State), Epoch: t.Epoch, Worker: t.Worker,
			Failures: clamp(t.Failures), Lost: clamp(t.Lost), LastExit: fromExit(t.LastExit),
		})
	}
	return p
}

// FromWorker converts a worker to protobuf.
func FromWorker(w *cluster.Worker) *clusterpb.Worker {
	return &clusterpb.Worker{
		Name: w.Name, Incarnation: w.Incarnation, Alive: w.Alive,
		Capacity: FromResources(w.Capacity), Free: FromResources(w.Free()), Tasks: clamp(len(w.Tasks())),
	}
}

func fromTaskID(id cluster.TaskID) *clusterpb.TaskID {
	return &clusterpb.TaskID{Job: uint64(id.Job), Index: clamp(id.Index)}
}

func toTaskID(p *clusterpb.TaskID) cluster.TaskID {
	return cluster.TaskID{Job: cluster.JobID(p.GetJob()), Index: int(p.GetIndex())}
}

// FromRegistration converts a registration to protobuf.
func FromRegistration(r cluster.Registration) *clusterpb.RegisterRequest {
	return &clusterpb.RegisterRequest{
		Worker: r.Worker, Capacity: FromResources(r.Capacity), Watchdog: r.Watchdog, Previous: r.Previous,
	}
}

// ToRegistration converts a registration from protobuf.
func ToRegistration(p *clusterpb.RegisterRequest) cluster.Registration {
	return cluster.Registration{
		Worker: p.GetWorker(), Capacity: ToResources(p.GetCapacity()), Watchdog: p.GetWatchdog(), Previous: p.GetPrevious(),
	}
}

// FromReport converts a worker's report to protobuf.
func FromReport(r cluster.WorkerReport) *clusterpb.WorkerReport {
	p := &clusterpb.WorkerReport{Worker: r.Worker, Incarnation: r.Incarnation, SentAtNs: int64(r.SentAt)}
	for _, t := range r.Tasks {
		p.Tasks = append(p.Tasks, &clusterpb.TaskReport{Task: fromTaskID(t.Task), Epoch: t.Epoch, Exit: fromExit(t.Exit)})
	}
	return p
}

// ToReport converts a worker's report from protobuf.
func ToReport(p *clusterpb.WorkerReport) cluster.WorkerReport {
	r := cluster.WorkerReport{Worker: p.GetWorker(), Incarnation: p.GetIncarnation(), SentAt: time.Duration(p.GetSentAtNs())}
	for _, t := range p.GetTasks() {
		r.Tasks = append(r.Tasks, cluster.TaskReport{Task: toTaskID(t.GetTask()), Epoch: t.GetEpoch(), Exit: toExit(t.GetExit())})
	}
	return r
}

// FromAssignments converts assignments to protobuf.
func FromAssignments(a cluster.Assignments) *clusterpb.Assignments {
	p := &clusterpb.Assignments{Worker: a.Worker, Incarnation: a.Incarnation, Version: a.Version, Fenced: a.Fenced, RenewedNs: int64(a.Renewed)}
	for _, t := range a.Tasks {
		p.Tasks = append(p.Tasks, &clusterpb.Assignment{Task: fromTaskID(t.Task), Epoch: t.Epoch, Stop: t.Stop, Spec: FromSpec(t.Spec)})
	}
	return p
}

// ToAssignments converts assignments from protobuf.
func ToAssignments(p *clusterpb.Assignments) cluster.Assignments {
	a := cluster.Assignments{Worker: p.GetWorker(), Incarnation: p.GetIncarnation(), Version: p.GetVersion(), Fenced: p.GetFenced(), Renewed: time.Duration(p.GetRenewedNs())}
	for _, t := range p.GetTasks() {
		a.Tasks = append(a.Tasks, cluster.Assignment{Task: toTaskID(t.GetTask()), Epoch: t.GetEpoch(), Stop: t.GetStop(), Spec: ToSpec(t.GetSpec())})
	}
	return a
}
