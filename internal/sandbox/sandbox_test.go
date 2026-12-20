package sandbox

import (
	"context"
	"math"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

const (
	approved = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	other    = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

var t0 = time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

func records() map[string]blueprintindex.Record {
	return map[string]blueprintindex.Record{
		"bpx":       {Approved: approved, Metering: blueprintindex.ModeHost, Valid: true},
		"openstack": {Approved: approved, Metering: blueprintindex.ModeAdapter, Valid: true},
		"pending":   {Metering: blueprintindex.ModeHost, Valid: true},
	}
}

func TestDecide(t *testing.T) {
	for _, c := range []struct {
		name    string
		run     Run
		wantBP  string
		skip    bool
		refused string
	}{
		{"match", Run{Tenant: "t", Blueprint: "bpx", Digest: approved}, "bpx", false, ""},
		{"absent", Run{Tenant: "t", Blueprint: "bpx"}, "_unattributed", false, RefusedAbsent},
		{"malformed", Run{Tenant: "t", Blueprint: "bpx", Digest: "sha256:" + strings.Repeat("A", 64)}, "_unattributed", false, RefusedMalformed},
		{"mismatch", Run{Tenant: "t", Blueprint: "bpx", Digest: other}, "_unattributed", false, RefusedMismatch},
		{"unknown blueprint", Run{Tenant: "t", Blueprint: "nope", Digest: approved}, "_unattributed", false, RefusedMismatch},
		{"no approved digest yet", Run{Tenant: "t", Blueprint: "pending", Digest: approved}, "_unattributed", false, RefusedMismatch},
		{"adapter", Run{Tenant: "t", Blueprint: "openstack", Digest: approved}, "", true, ""},
	} {
		v, refused := Decide(c.run, records())
		if v.Blueprint != c.wantBP || v.Skip != c.skip || refused != c.refused {
			t.Errorf("%s: %+v %q", c.name, v, refused)
		}
	}
}

type fakeCluster struct {
	runs map[string]Run
	pods []corev1.Pod
	pvcs []corev1.PersistentVolumeClaim
}

func (f *fakeCluster) Runs(context.Context) (map[string]Run, error) { return f.runs, nil }
func (f *fakeCluster) Records(context.Context) (map[string]blueprintindex.Record, error) {
	return records(), nil
}
func (f *fakeCluster) Pods(_ context.Context, ns []string) ([]corev1.Pod, error) {
	return f.pods, nil
}
func (f *fakeCluster) PVCs(_ context.Context, ns []string) ([]corev1.PersistentVolumeClaim, error) {
	return f.pvcs, nil
}

type fakeSink struct {
	mu   sync.Mutex
	recs []showback.UsageRecord
}

func (s *fakeSink) Post(_ context.Context, r []showback.UsageRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recs = append(s.recs, r...)
	return nil
}

func pod(ns string) corev1.Pod {
	st := metav1.NewTime(t0.Add(-time.Hour))
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "probe"},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("1Gi")}}}},
			InitContainers: []corev1.Container{{Name: "i", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("9")}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, StartTime: &st},
	}
}

func drive(run Run) []showback.UsageRecord {
	fc := &fakeCluster{runs: map[string]Run{"bp-sbx-r1": run}, pods: []corev1.Pod{pod("bp-sbx-r1")}}
	sink := &fakeSink{}
	var now time.Time
	r := &Runner{Cfg: Config{Org: "o", Source: "host-meter", Interval: 5 * time.Minute, Poll: 30 * time.Second, Grace: 30 * time.Second, MaxLate: 10 * time.Minute,
		Metrics: map[string]bool{"compute.cpu": true, "compute.memory": true, "storage.pvc": true}},
		Cluster: fc, Sink: sink, Log: logr.Discard(), Metrics: NewMetrics(nil), Now: func() time.Time { return now }}
	for now = t0.Add(10 * time.Second); now.Before(t0.Add(6 * time.Minute)); now = now.Add(30 * time.Second) {
		r.Tick(context.Background())
	}
	return sink.recs
}

func TestSandboxRunIsMeteredUnderItsStampedTenantAndBlueprint(t *testing.T) {
	recs := drive(Run{Tenant: "sandbox-test", Blueprint: "bpx", Digest: approved})
	var cpu, mem float64
	for _, r := range recs {
		if !r.WindowStart.Equal(t0) {
			continue
		}
		if r.Tenant != "sandbox-test" || r.Blueprint != "bpx" || r.ResourceID != "bp-sbx-r1/bpx" || r.Source != "host-meter" || r.CompositionID != "" {
			t.Fatalf("%+v", r)
		}
		switch r.Metric {
		case "compute.cpu":
			cpu = r.Quantity
		case "compute.memory":
			mem = r.Quantity
		}
	}
	if math.Abs(cpu-0.5) > 1e-9 || math.Abs(mem-1) > 1e-9 {
		t.Errorf("cpu %v mem %v (init containers must not count)", cpu, mem)
	}
}

func TestSandboxRecordIDIsTheOneThePreviousMeterWrote(t *testing.T) {
	recs := drive(Run{Tenant: "sandbox-test", Blueprint: "bpx", Digest: approved})
	for _, r := range recs {
		want := showback.RecordID("host-meter", "o", "sandbox-test", "bpx", "bp-sbx-r1/bpx", r.Metric, r.WindowStart)
		if r.RecordID != want {
			t.Fatalf("a re-collected window would no longer replace the first: %s != %s", r.RecordID, want)
		}
	}
}

func TestSandboxRefusalBillsUnattributedAndAdapterIsSkipped(t *testing.T) {
	for _, r := range drive(Run{Tenant: "sandbox-test", Blueprint: "bpx", Digest: other}) {
		if r.Blueprint != "_unattributed" {
			t.Fatalf("%+v", r)
		}
	}
	if recs := drive(Run{Tenant: "sandbox-test", Blueprint: "openstack", Digest: approved}); len(recs) != 0 {
		t.Fatalf("an adapter-metered run produced %d records", len(recs))
	}
}

func TestKubeRunsNeedATenantAnnotation(t *testing.T) {
	ns := func(name string, ann map[string]string) *corev1.Namespace {
		return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{RunLabel: "r", BlueprintLabel: "bpx"}, Annotations: ann}}
	}
	k := &Kube{Reader: fake.NewClientBuilder().WithObjects(ns("a", map[string]string{TenantAnnotation: "sandbox-test", ChartDigestAnnotation: approved}), ns("b", nil)).Build()}
	runs, err := k.Runs(context.Background())
	if err != nil || len(runs) != 1 || runs["a"].Tenant != "sandbox-test" || runs["a"].Digest != approved || runs["a"].Blueprint != "bpx" {
		t.Fatalf("%+v %v", runs, err)
	}
}

// A pod that stops (SIGTERM) in the middle of a window must not take that window with it: the
// window is closed grace after it ends, and nobody is left to close it.
func TestStopFlushesTheWindowInProgress(t *testing.T) {
	fc := &fakeCluster{runs: map[string]Run{"bp-sbx-r1": {Tenant: "sandbox-test", Blueprint: "bpx", Digest: approved}}, pods: []corev1.Pod{pod("bp-sbx-r1")}}
	sink := &fakeSink{}
	var now time.Time
	r := &Runner{Cfg: Config{Org: "o", Source: "host-meter", Interval: 5 * time.Minute, Poll: 30 * time.Second, Grace: 30 * time.Second, MaxLate: 10 * time.Minute,
		Metrics: map[string]bool{"compute.cpu": true, "compute.memory": true, "storage.pvc": true}},
		Cluster: fc, Sink: sink, Log: logr.Discard(), Metrics: NewMetrics(nil), Now: func() time.Time { return now }}
	for now = t0.Add(10 * time.Second); now.Before(t0.Add(4 * time.Minute)); now = now.Add(30 * time.Second) {
		r.Tick(context.Background())
	}
	for _, rec := range sink.recs {
		if rec.WindowStart.Equal(t0) {
			t.Fatalf("the window has not ended, nothing is due yet: %+v", rec)
		}
	}
	before := len(sink.recs) // the 09:55 window the first sample straddled
	ctx, stop := context.WithCancel(context.Background())
	stop() // SIGTERM
	r.Start(ctx)
	var cpu float64
	var n int
	for _, rec := range sink.recs[before:] {
		if !rec.WindowStart.Equal(t0) {
			t.Fatalf("unexpected window %v", rec.WindowStart)
		}
		n++
		if rec.Metric == "compute.cpu" {
			cpu = rec.Quantity
		}
	}
	if n != 2 {
		t.Fatalf("want cpu and memory of the open window, got %d records", n)
	}
	// Sampled for about 4 of the 5 minutes: the span nobody sampled counts for nothing.
	if cpu <= 0.35 || cpu >= 0.45 {
		t.Errorf("cpu %v, want about 0.5 x 4/5", cpu)
	}
}

// A successor posts the same window again and replaces it: ids are the same, so nothing doubles.
func TestFlushedWindowKeepsItsRecordIDs(t *testing.T) {
	fc := &fakeCluster{runs: map[string]Run{"bp-sbx-r1": {Tenant: "sandbox-test", Blueprint: "bpx", Digest: approved}}, pods: []corev1.Pod{pod("bp-sbx-r1")}}
	sink := &fakeSink{}
	now := t0.Add(2 * time.Minute)
	r := &Runner{Cfg: Config{Org: "o", Source: "host-meter", Interval: 5 * time.Minute, Poll: 30 * time.Second, Grace: 30 * time.Second, MaxLate: 10 * time.Minute,
		Metrics: map[string]bool{"compute.cpu": true}},
		Cluster: fc, Sink: sink, Log: logr.Discard(), Metrics: NewMetrics(nil), Now: func() time.Time { return now }}
	r.Tick(context.Background())
	r.Flush(context.Background())
	if len(sink.recs) != 1 {
		t.Fatalf("%d records", len(sink.recs))
	}
	if want := showback.RecordID("host-meter", "o", "sandbox-test", "bpx", "bp-sbx-r1/bpx", "compute.cpu", t0); sink.recs[0].RecordID != want {
		t.Fatalf("%s != %s", sink.recs[0].RecordID, want)
	}
	r.Flush(context.Background()) // drained: a second flush posts nothing
	if len(sink.recs) != 1 {
		t.Fatalf("a second flush posted again: %d", len(sink.recs))
	}
}
