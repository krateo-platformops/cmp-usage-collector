package hostmeter

import (
	"context"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

type blueprintIndex = blueprintindex.Index

type fakeCluster struct {
	tenants map[string]string
	pods    []corev1.Pod
	pvcs    []corev1.PersistentVolumeClaim
	// ctrs are the kubelet's containers by "ns/pod/container": the counter is rate x (clock - start).
	ctrs     map[string]fakeCtr
	clock    *time.Time
	statsErr error
	podsErr  error
	grants   *Grants
	index    *blueprintIndex
	runs     map[string]SandboxRun
	records  map[string]blueprintindex.Record
	claims   *blueprintindex.ClaimSet
}

func (f *fakeCluster) TenantClaims(context.Context) (*blueprintindex.ClaimSet, error) {
	return f.claims, nil
}

func (f *fakeCluster) TenantNamespaces(context.Context) (map[string]string, error) {
	return f.tenants, nil
}
func (f *fakeCluster) SandboxRuns(context.Context) (map[string]SandboxRun, error) {
	out := map[string]SandboxRun{}
	for k, v := range f.runs {
		out[k] = v
	}
	return out, nil
}
func (f *fakeCluster) Records(context.Context) (map[string]blueprintindex.Record, error) {
	return f.records, nil
}
func (f *fakeCluster) Pods(_ context.Context, _ []string) ([]corev1.Pod, error) {
	return f.pods, f.podsErr
}
func (f *fakeCluster) PVCs(context.Context, []string) ([]corev1.PersistentVolumeClaim, error) {
	return f.pvcs, nil
}

type fakeCtr struct {
	start    time.Time
	rate     float64 // cores
	memBytes float64
}

func (f *fakeCluster) Summary(context.Context) (map[string]map[string]ContainerStat, error) {
	out := map[string]map[string]ContainerStat{}
	for k, c := range f.ctrs {
		parts := strings.SplitN(k, "/", 3)
		pk := parts[0] + "/" + parts[1]
		if out[pk] == nil {
			out[pk] = map[string]ContainerStat{}
		}
		var nanos uint64
		if f.clock.After(c.start) {
			nanos = uint64(c.rate * f.clock.Sub(c.start).Seconds() * 1e9)
		}
		out[pk][parts[2]] = ContainerStat{Start: c.start, CPUNanos: nanos, MemBytes: c.memBytes}
	}
	return out, f.statsErr
}

// allGranted is the default rollout: both test blueprints rolled out to everyone.
var allGranted = ParseGrants(map[string]string{"bpx.stage": "all", "bpy.stage": "all"})

func (f *fakeCluster) Grants(context.Context) (*Grants, error) {
	if f.grants == nil {
		return allGranted, nil
	}
	return f.grants, nil
}
func (f *fakeCluster) Index(context.Context) (*blueprintIndex, error) { return f.index, nil }

type fakeSink struct {
	mu  sync.Mutex
	got [][]showback.UsageRecord
	err error
}

func (s *fakeSink) Post(_ context.Context, r []showback.UsageRecord) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil {
		return s.err
	}
	s.got = append(s.got, append([]showback.UsageRecord(nil), r...))
	return nil
}

func (s *fakeSink) all() []showback.UsageRecord {
	var out []showback.UsageRecord
	for _, b := range s.got {
		out = append(out, b...)
	}
	return out
}

const (
	dX    = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	dY    = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	dO    = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	dP    = "sha256:4444444444444444444444444444444444444444444444444444444444444444"
	dZ    = "sha256:5555555555555555555555555555555555555555555555555555555555555555"
	chart = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
)

func indexOf(entries map[string]struct {
	mode    string
	digests []string
}) *blueprintIndex {
	var cms []corev1.ConfigMap
	for name, e := range entries {
		b := blueprintindex.NewBlueprint(name)
		b.Mode = e.mode
		b.Merge(chart, e.digests)
		cm := corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: blueprintindex.CMPrefix + name, Namespace: blueprintindex.Namespace, ResourceVersion: "1"}}
		b.Encode(&cm)
		cms = append(cms, cm)
	}
	ix, _ := blueprintindex.Build(cms)
	return ix
}

func ctrPod(ns, name string, synced bool, started time.Time, finished time.Time, cpu, mem string, containers ...[2]string) corev1.Pod {
	p := corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, UID: types.UID(ns + "/" + name), Labels: map[string]string{}}}
	if synced {
		p.Labels[ManagedByLabel] = "vc"
	}
	for _, c := range containers { // {name, imageID}
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c[0], Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}})
		st := corev1.ContainerStatus{Name: c[0], ImageID: c[1]}
		if finished.IsZero() {
			st.State.Running = &corev1.ContainerStateRunning{StartedAt: metav1.NewTime(started)}
		} else {
			st.State.Terminated = &corev1.ContainerStateTerminated{StartedAt: metav1.NewTime(started), FinishedAt: metav1.NewTime(finished)}
		}
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, st)
	}
	return p
}

type entry = struct {
	mode    string
	digests []string
}

func newRunner(fc *fakeCluster, sink Sink, clock *time.Time) *Runner {
	if fc.clock == nil {
		fc.clock = clock
	}
	return &Runner{
		Cfg: Config{Org: "org", Source: DefaultSource, Interval: 5 * time.Minute, Grace: 30 * time.Second, MaxLate: 10 * time.Minute,
			Metrics: map[string]bool{MetricCPU: true, MetricMemory: true, MetricPVC: true, MetricActive: true}, PlatformBlueprint: "platform"},
		Cluster: fc, Sink: sink, Log: logr.Discard(), Metrics: NewMetrics(nil),
		Now: func() time.Time { return *clock },
	}
}
