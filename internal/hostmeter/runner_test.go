package hostmeter

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

var t0 = time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

func imgID(d string) string { return "registry.example/app@" + d }

// drive ticks the runner every 30s from..to inclusive.
func drive(r *Runner, clock *time.Time, from, to time.Time) {
	for t := from; !t.After(to); t = t.Add(30 * time.Second) {
		*clock = t
		r.Tick(context.Background())
	}
}

func find(recs []showback.UsageRecord, resource, metric string) *showback.UsageRecord {
	for i := range recs {
		if recs[i].ResourceID == resource && recs[i].Metric == metric {
			return &recs[i]
		}
	}
	return nil
}

func near(t *testing.T, got, want float64, what string) {
	t.Helper()
	if math.Abs(got-want) > 1e-6 {
		t.Fatalf("%s = %v, want %v", what, got, want)
	}
}

func baseIndex() *blueprintIndex {
	return indexOf(map[string]entry{
		"bpx":       {"host", []string{dX}},
		"bpy":       {"host", []string{dY}},
		"openstack": {"adapter", []string{dO}},
		"platform":  {"host", []string{dP}},
	})
}

func TestAttributionAndBuckets(t *testing.T) {
	start := t0.Add(-time.Hour)
	// The tenant is lying: pX's labels claim blueprint bpy.
	pX := ctrPod("t-alice", "px", true, start, time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dX)})
	pX.Labels["krateo.io/blueprint"] = "bpy"
	pX.Annotations = map[string]string{"krateo.io/blueprint": "bpy"}
	pods := []corev1.Pod{
		pX,
		ctrPod("t-alice", "py", true, start, time.Time{}, "250m", "512Mi", [2]string{"c", imgID(dY)}),
		ctrPod("t-alice", "pu", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dZ)}),
		ctrPod("t-alice", "vc-0", false, start, time.Time{}, "2", "2Gi", [2]string{"c", imgID(dZ)}), // control plane: not synced
		ctrPod("t-alice", "pplat", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dP)}),
		ctrPod("t-alice", "pos", true, start, time.Time{}, "4", "8Gi", [2]string{"c", imgID(dO)}), // adapter-metered
		ctrPod("kube-system", "dns", false, start, time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)}),
	}
	fc := &fakeCluster{tenants: map[string]string{"t-alice": "alice"}, pods: pods, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))

	recs := sink.all()
	if len(recs) == 0 {
		t.Fatal("nothing posted")
	}
	for _, rec := range recs {
		if rec.Source != DefaultSource || rec.Org != "org" || rec.Tenant != "alice" {
			t.Fatalf("bad stamp: %+v", rec)
		}
		if !rec.WindowStart.Equal(t0) || !rec.WindowEnd.Equal(t0.Add(5*time.Minute)) {
			t.Fatalf("window %v..%v", rec.WindowStart, rec.WindowEnd)
		}
		if rec.Blueprint == "openstack" || rec.ResourceID == "t-alice/openstack" {
			t.Fatalf("adapter-mode blueprint metered: %+v", rec)
		}
		if rec.Tags["namespace"] == "kube-system" {
			t.Fatal("out-of-scope namespace metered")
		}
	}
	near(t, find(recs, "t-alice/bpx", MetricCPU).Quantity, 0.5, "bpx cpu")
	near(t, find(recs, "t-alice/bpx", MetricMemory).Quantity, 1, "bpx mem GiB")
	near(t, find(recs, "t-alice/bpx", MetricActive).Quantity, 1, "bpx active: one instance held over the window")
	if find(recs, "t-alice/bpx", MetricActive).Unit != UnitInstance {
		t.Fatal("unit")
	}
	near(t, find(recs, "t-alice/bpy", MetricCPU).Quantity, 0.25, "bpy cpu")
	if find(recs, "t-alice/bpy", MetricCPU).Blueprint != "bpy" || find(recs, "t-alice/bpx", MetricCPU).Blueprint != "bpx" {
		t.Fatal("blueprint field")
	}
	near(t, find(recs, "t-alice/_unattributed", MetricCPU).Quantity, 0.1, "unattributed cpu")
	if find(recs, "t-alice/_unattributed", MetricActive) != nil || find(recs, "t-alice/_platform", MetricActive) != nil {
		t.Fatal("fallback buckets must not carry the blueprint fee metric")
	}
	// vc-0 (2 cores, host-side control plane) and pplat (digest in the platform entry) -> _platform.
	near(t, find(recs, "t-alice/_platform", MetricCPU).Quantity, 2.1, "platform cpu")
	if find(recs, "t-alice/_platform", MetricCPU).Blueprint != BlueprintPlatform {
		t.Fatal("platform blueprint value")
	}
}

func TestWindowMath(t *testing.T) {
	ws, we := Window(time.Date(2026, 12, 5, 10, 7, 33, 0, time.UTC), 5*time.Minute)
	if !ws.Equal(t0.Add(5*time.Minute)) || !we.Equal(t0.Add(10*time.Minute)) {
		t.Fatalf("%v %v", ws, we)
	}
	ws, _ = Window(t0, 5*time.Minute)
	if !ws.Equal(t0) {
		t.Fatal("boundary belongs to the window it starts")
	}
}

func TestMaxOfRequestsAndUsage(t *testing.T) {
	start := t0.Add(-time.Hour)
	p := ctrPod("t-a", "p", true, start, time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dX)})
	// CPU: a counter running at 2 cores, above the request; memory below the request.
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(),
		ctrs: map[string]fakeCtr{"t-a/p/c": {start: start, rate: 2, memBytes: 256 << 20}}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0, t0.Add(5*time.Minute+40*time.Second))
	recs := sink.all()
	cpu := find(recs, "t-a/bpx", MetricCPU)
	near(t, cpu.Quantity, 2, "cpu takes the larger usage: counter delta over the window / window seconds")
	if cpu.Tags["basis"] != "usage" {
		t.Fatalf("basis %v", cpu.Tags)
	}
	mem := find(recs, "t-a/bpx", MetricMemory)
	near(t, mem.Quantity, 1, "memory takes the larger request")
	if mem.Tags["basis"] != "requests" {
		t.Fatalf("basis %v", mem.Tags)
	}
}

func TestKubeletStatsUnavailableBillsRequests(t *testing.T) {
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(), statsErr: errors.New("node unreadable")}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	near(t, find(sink.all(), "t-a/bpx", MetricCPU).Quantity, 0.5, "cpu")
}

// A missed tick loses no CPU: the counter's next delta covers the gap.
func TestCounterDeltaSurvivesMissedTicks(t *testing.T) {
	start := t0.Add(-time.Hour)
	p := ctrPod("t-a", "p", true, start, time.Time{}, "10m", "1Mi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(),
		ctrs: map[string]fakeCtr{"t-a/p/c": {start: start, rate: 1}}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0, t0.Add(time.Minute))
	fc.podsErr = errors.New("down")
	drive(r, &clock, t0.Add(90*time.Second), t0.Add(4*time.Minute))
	fc.podsErr = nil
	drive(r, &clock, t0.Add(4*time.Minute+30*time.Second), t0.Add(5*time.Minute+40*time.Second))
	near(t, find(sink.all(), "t-a/bpx", MetricCPU).Quantity, 1, "cpu across a 2.5 minute outage")
}

// A meter that starts mid-life baselines a long-running container at its counter, so CPU used
// before it started measuring is not billed into the window.
func TestRestartBaselinesLongRunningContainer(t *testing.T) {
	start := t0.Add(-time.Hour)
	p := ctrPod("t-a", "p", true, start, time.Time{}, "10m", "1Mi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(),
		ctrs: map[string]fakeCtr{"t-a/p/c": {start: start, rate: 1}}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(150*time.Second), t0.Add(5*time.Minute+40*time.Second))
	near(t, find(sink.all(), "t-a/bpx", MetricCPU).Quantity, 0.5, "cpu measured from the baseline on")
}

// A container that STARTED inside the open window counts from 0 even when first seen late.
func TestContainerStartedInWindowCountsFromZero(t *testing.T) {
	start := t0.Add(60 * time.Second)
	p := ctrPod("t-a", "p", true, start, time.Time{}, "10m", "1Mi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(),
		ctrs: map[string]fakeCtr{"t-a/p/c": {start: start, rate: 1}}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(200*time.Second), t0.Add(6*time.Minute))
	near(t, find(sink.all(), "t-a/bpx", MetricCPU).Quantity, 240.0/300, "cpu from the container's own start")
}

// A container instance that restarts (new start time, counter back to 0) counts from 0.
func TestNewInstanceCountsFromZero(t *testing.T) {
	s1 := t0.Add(-time.Hour)
	p := ctrPod("t-a", "p", true, s1, time.Time{}, "10m", "1Mi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(),
		ctrs: map[string]fakeCtr{"t-a/p/c": {start: s1, rate: 0}}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0, t0.Add(2*time.Minute))
	fc.ctrs["t-a/p/c"] = fakeCtr{start: t0.Add(2*time.Minute + 30*time.Second), rate: 1}
	drive(r, &clock, t0.Add(3*time.Minute), t0.Add(5*time.Minute+40*time.Second))
	near(t, find(sink.all(), "t-a/bpx", MetricCPU).Quantity, 150.0/300, "new instance from 0")
}

func TestEntitlementFilter(t *testing.T) {
	mk := func(grants map[string]string, tenant string) []showback.UsageRecord {
		p := ctrPod("t-"+tenant, "p", true, t0.Add(-time.Hour), time.Time{}, "100m", "1Mi", [2]string{"c", imgID(dX)})
		fc := &fakeCluster{tenants: map[string]string{"t-" + tenant: tenant}, pods: []corev1.Pod{p}, index: baseIndex(), grants: ParseGrants(grants)}
		sink := &fakeSink{}
		var clock time.Time
		r := newRunner(fc, sink, &clock)
		drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
		return sink.all()
	}
	cases := []struct {
		name   string
		grants map[string]string
		want   string
	}{
		{"stage all", map[string]string{"bpx.stage": "all"}, "bpx"},
		{"selected and listed", map[string]string{"bpx.stage": "selected", "bpx.tenants": "other, alice"}, "bpx"},
		{"selected, not listed", map[string]string{"bpx.stage": "selected", "bpx.tenants": "bob"}, BlueprintUnattributed},
		{"platform stage is not a tenant grant", map[string]string{"bpx.stage": "platform"}, BlueprintUnattributed},
		{"no stage", map[string]string{}, BlueprintUnattributed},
		{"unknown stage", map[string]string{"bpx.stage": "later"}, BlueprintUnattributed},
	}
	for _, c := range cases {
		recs := mk(c.grants, "alice")
		if find(recs, "t-alice/"+c.want, MetricCPU) == nil {
			t.Errorf("%s: no cpu row for %s: %+v", c.name, c.want, recs)
		}
		if c.want != "bpx" && find(recs, "t-alice/bpx", MetricActive) != nil {
			t.Errorf("%s: blueprint fee metric emitted without a grant", c.name)
		}
	}
	// the platform entry and adapter blueprints are not filtered by grants
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "100m", "1Mi", [2]string{"c", imgID(dP)}, [2]string{"d", imgID(dO)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(), grants: ParseGrants(nil)}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	if find(sink.all(), "t-a/_platform", MetricCPU) == nil || find(sink.all(), "t-a/openstack", MetricCPU) != nil || find(sink.all(), "t-a/_unattributed", MetricCPU) != nil {
		t.Fatalf("platform/adapter filtering: %+v", sink.all())
	}
}

func TestGrantsParse(t *testing.T) {
	g := ParseGrants(map[string]string{"a.stage": "selected", "a.tenants": " x ,y,, ", "b.stage": "all", "b.last-test": "Passed;1;2"})
	if !g.Granted("a", "x") || !g.Granted("a", "y") || g.Granted("a", "z") || !g.Granted("b", "anyone") || g.Granted("c", "x") {
		t.Fatal("grants")
	}
	var nilG *Grants
	if nilG.Granted("a", "x") {
		t.Fatal("nil grants grant nothing")
	}
}

func TestPartialLifetimeAndDeletedPod(t *testing.T) {
	// started 2m30s into the window: half the window.
	late := ctrPod("t-a", "late", true, t0.Add(150*time.Second), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	// a job that finished after 60s.
	job := ctrPod("t-a", "job", true, t0.Add(30*time.Second), t0.Add(90*time.Second), "1", "1Gi", [2]string{"c", imgID(dY)})
	// a pod deleted mid-window: last seen by the tick at 10:02:10, gone afterwards.
	gone := ctrPod("t-a", "gone", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dZ)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	fc.pods = []corev1.Pod{late, job, gone}
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(2*time.Minute+10*time.Second))
	fc.pods = []corev1.Pod{late, job}
	drive(r, &clock, t0.Add(2*time.Minute+40*time.Second), t0.Add(5*time.Minute+40*time.Second))
	recs := sink.all()
	near(t, find(recs, "t-a/bpx", MetricCPU).Quantity, 0.5, "late pod")
	near(t, find(recs, "t-a/bpx", MetricActive).Quantity, 1, "late pod still counts as one active instance")
	near(t, find(recs, "t-a/bpy", MetricCPU).Quantity, 60.0/300, "short job, exact from timestamps")
	near(t, find(recs, "t-a/_unattributed", MetricCPU).Quantity, 130.0/300, "deleted pod billed until last seen")
}

func TestPVCAttribution(t *testing.T) {
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "100m", "1Gi", [2]string{"c", imgID(dX)})
	p.Spec.Volumes = []corev1.Volume{{Name: "d", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "data"}}}}
	sc := "fast"
	mk := func(name string) corev1.PersistentVolumeClaim {
		return corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "t-a", Name: name},
			Spec: corev1.PersistentVolumeClaimSpec{StorageClassName: &sc},
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound,
				Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}}}
	}
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex(),
		pvcs: []corev1.PersistentVolumeClaim{mk("data"), mk("orphan")}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	recs := sink.all()
	near(t, find(recs, "t-a/bpx/fast", MetricPVC).Quantity, 10, "mounted pvc -> mounting pod's blueprint")
	near(t, find(recs, "t-a/_unattributed/fast", MetricPVC).Quantity, 10, "unmounted pvc")
}

func TestMixedPodSplitAndSharedDigest(t *testing.T) {
	mixed := ctrPod("t-a", "mixed", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"a", imgID(dX)}, [2]string{"b", imgID(dY)})
	shared := ctrPod("t-a", "shared", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	ix := indexOf(map[string]entry{"bpx": {"host", []string{dX}}, "bpy": {"host", []string{dY, dX}}})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{mixed}, index: ix}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	// dX is in both bpx and bpy: it proves neither.
	near(t, find(sink.all(), "t-a/_unattributed", MetricCPU).Quantity, 1, "shared digest")
	near(t, find(sink.all(), "t-a/bpy", MetricCPU).Quantity, 1, "the other container still attributes by its own digest")
	_ = shared
}

func TestNothingWrittenWhenHostUnreadableThenGap(t *testing.T) {
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(4*time.Minute+40*time.Second))
	fc.podsErr = errors.New("apiserver down") // every sample from here on fails
	drive(r, &clock, t0.Add(5*time.Minute+10*time.Second), t0.Add(5*time.Minute+10*time.Second+11*time.Minute))
	if len(sink.all()) != 0 {
		t.Fatalf("a window that could not be read was written: %+v", sink.all())
	}
}

func TestTransientPostFailureIsRetriedWithSameIDs(t *testing.T) {
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex()}
	sink := &fakeSink{err: errors.New("showback down")}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	if len(sink.all()) != 0 {
		t.Fatal("posted while down")
	}
	sink.err = nil
	drive(r, &clock, t0.Add(6*time.Minute), t0.Add(6*time.Minute))
	first := append([]showback.UsageRecord(nil), sink.all()...)
	if len(first) == 0 {
		t.Fatal("window not retried")
	}
	// A second runner over the same state (a restart replaying the window) produces the same ids.
	sink2 := &fakeSink{}
	var clock2 time.Time
	r2 := newRunner(fc, sink2, &clock2)
	drive(r2, &clock2, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	second := sink2.all()
	if len(first) != len(second) {
		t.Fatalf("%d vs %d records", len(first), len(second))
	}
	for i := range first {
		if first[i].RecordID != second[i].RecordID {
			t.Fatalf("record %d id differs on replay: %s vs %s", i, first[i].RecordID, second[i].RecordID)
		}
	}
}

func TestPermanentRefusalNotRetried(t *testing.T) {
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex()}
	calls := 0
	sink := sinkFunc(func(context.Context, []showback.UsageRecord) error {
		calls++
		return &showback.PermanentError{Status: 400, Body: "no"}
	})
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(8*time.Minute))
	if calls != 1 {
		t.Fatalf("posted %d times", calls)
	}
}

type sinkFunc func(context.Context, []showback.UsageRecord) error

func (f sinkFunc) Post(ctx context.Context, r []showback.UsageRecord) error { return f(ctx, r) }

func TestMetricSetRestrictsOutput(t *testing.T) {
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	r.Cfg.Metrics = map[string]bool{MetricActive: true}
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	for _, rec := range sink.all() {
		if rec.Metric != MetricActive {
			t.Fatalf("emitted %s", rec.Metric)
		}
	}
	if len(sink.all()) != 1 {
		t.Fatalf("%d records", len(sink.all()))
	}
}

func TestRecordIDIsShowbackDeterministicID(t *testing.T) {
	// Vector shared with the collector's own RecordID test: the meter must use that function.
	p := ctrPod("t-a", "p", true, t0.Add(-time.Hour), time.Time{}, "1", "1Gi", [2]string{"c", imgID(dX)})
	fc := &fakeCluster{tenants: map[string]string{"t-a": "a"}, pods: []corev1.Pod{p}, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	for _, rec := range sink.all() {
		want := showback.RecordID(DefaultSource, "org", "a", rec.Blueprint, rec.ResourceID, rec.Metric, t0)
		if rec.RecordID != want {
			t.Fatalf("%s: %s != %s", rec.Metric, rec.RecordID, want)
		}
		if len(rec.RecordID) != 32 {
			t.Fatal("id length")
		}
	}
}

func TestUnindexedDigestsPerTenant(t *testing.T) {
	start := t0.Add(-time.Hour)
	pods := []corev1.Pod{
		// alice: two pods on the same unknown digest count once; an indexed one and the control plane never count.
		ctrPod("t-alice", "u1", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dZ)}),
		ctrPod("t-alice", "u2", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dZ)}),
		ctrPod("t-alice", "px", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dX)}),
		ctrPod("t-alice", "vc-0", false, start, time.Time{}, "2", "2Gi", [2]string{"c", imgID(dZ)}),
		// bob runs nothing unknown.
		ctrPod("t-bob", "px", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dY)}),
	}
	fc := &fakeCluster{tenants: map[string]string{"t-alice": "alice", "t-bob": "bob"}, pods: pods, index: baseIndex()}
	var clock time.Time
	r := newRunner(fc, &fakeSink{}, &clock)
	r.Metrics = NewMetrics(nil)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(70*time.Second))
	if got := testutil.ToFloat64(r.Metrics.unindexed.WithLabelValues("alice")); got != 1 {
		t.Fatalf("alice unindexed digests = %v, want 1", got)
	}
	if n := testutil.CollectAndCount(r.Metrics.unindexed); n != 1 {
		t.Fatalf("series = %d, want only alice", n)
	}
}
