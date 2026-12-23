package wire

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/nitish-elangovanutexas/mini-borg/internal/cluster"
	"github.com/nitish-elangovanutexas/mini-borg/proto/clusterpb"
)

var fullSpec = cluster.JobSpec{
	Name: "job", Command: []string{"a", "b"}, Replicas: 3, Resources: cluster.Resources{CPUMilli: 1, MemoryBytes: 2},
	Strategy: cluster.Spread, MaxRetries: 4, DisconnectTimeout: 5 * time.Second,
}

// requireNoZeroField makes the round trips below fail when a field is added to a
// type but not to its conversion.
func requireNoZeroField(t *testing.T, v any) {
	t.Helper()
	for i, rv := 0, reflect.ValueOf(v); i < rv.NumField(); i++ {
		if rv.Field(i).IsZero() {
			t.Fatalf("test value has no %T.%s", v, rv.Type().Field(i).Name)
		}
	}
}

func TestRoundTrips(t *testing.T) {
	requireNoZeroField(t, fullSpec)
	if got := ToSpec(FromSpec(fullSpec)); !reflect.DeepEqual(got, fullSpec) {
		t.Errorf("spec: %+v", got)
	}

	report := cluster.WorkerReport{Worker: "w", Incarnation: 5, SentAt: 7, Tasks: []cluster.TaskReport{
		{Task: cluster.TaskID{Job: 1, Index: 2}, Epoch: 3, Exit: &cluster.Exit{Code: -1, Reason: "x", Disconnected: true}},
		{Task: cluster.TaskID{Job: 2}, Epoch: 1},
	}}
	requireNoZeroField(t, report)
	requireNoZeroField(t, report.Tasks[0])
	requireNoZeroField(t, *report.Tasks[0].Exit)
	b, err := proto.Marshal(FromReport(report))
	if err != nil {
		t.Fatal(err)
	}
	var p clusterpb.WorkerReport
	if err := proto.Unmarshal(b, &p); err != nil {
		t.Fatal(err)
	}
	if got := ToReport(&p); !reflect.DeepEqual(got, report) {
		t.Errorf("report: %+v", got)
	}

	as := cluster.Assignments{Worker: "w", Incarnation: 5, Version: 6, Fenced: true, Renewed: 7, Tasks: []cluster.Assignment{
		{Task: cluster.TaskID{Job: 1, Index: 2}, Epoch: 3, Stop: true, Spec: fullSpec},
	}}
	requireNoZeroField(t, as)
	requireNoZeroField(t, as.Tasks[0])
	if got := ToAssignments(FromAssignments(as)); !reflect.DeepEqual(got, as) {
		t.Errorf("assignments: %+v", got)
	}

	registration := cluster.Registration{Worker: "w", Capacity: fullSpec.Resources, Watchdog: true, Previous: 4}
	requireNoZeroField(t, registration)
	if got := ToRegistration(FromRegistration(registration)); got != registration {
		t.Errorf("registration: %+v", got)
	}
}

func TestOutOfRangeValuesStayInvalid(t *testing.T) {
	spec := fullSpec
	spec.Replicas = 1<<32 + 1 // would wrap around to 1
	if err := ToSpec(FromSpec(spec)).Validate(); err == nil {
		t.Error("a huge replica count became valid")
	}
	p := FromSpec(fullSpec)
	p.DisconnectTimeoutMs = 1<<58 + 1 // would wrap around when turned into nanoseconds
	if err := ToSpec(p).Validate(); err == nil {
		t.Error("a huge disconnect timeout became valid")
	}
	if got := toExit(&clusterpb.Exit{Reason: strings.Repeat("x", 10000)}); len(got.Reason) > cluster.MaxReasonBytes {
		t.Errorf("reason of %d bytes was accepted", len(got.Reason))
	}
}
