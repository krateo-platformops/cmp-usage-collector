package integrity_test

import (
	"context"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/integrity"
)

func cfg() integrity.Config {
	return integrity.Config{
		ComputeSelectors: []labels.Selector{
			labels.SelectorFromSet(labels.Set{"application": "nova", "component": "compute"}),
			labels.SelectorFromSet(labels.Set{"application": "libvirt"}),
		},
		BusyCores: 1, CPURatio: 1.5, CPUSlackCores: 1, MemRatio: 1.5, MemSlackMiB: 2048, StorageTolerance: 0.1, ConsecutiveWindows: 3,
	}
}

func rep(inst, vcpu, ram, gb float64) integrity.Reported {
	return integrity.Reported{Instances: inst, VCPU: vcpu, RAMMiB: ram, StorageGiB: gb,
		Has: map[string]bool{"instances.count": true, "vcpu.used": true, "ram.used": true, "storage.used": true}}
}

func states(cs []integrity.Check) map[string]string {
	m := map[string]string{}
	for _, c := range cs {
		m[c.Name] = c.State
	}
	return m
}

func TestEvaluateThresholds(t *testing.T) {
	c := cfg()
	host := integrity.Host{ComputePods: 1, Source: "usage", CPUCores: 3.2, MemMiB: 9000}
	cases := []struct {
		name string
		r    integrity.Reported
		want map[string]string
	}{
		// 0 instances while 3.2 cores burn: busy; 3.2 > 0*1.5+1; 9000 > 0*1.5+2048.
		{"zero report", rep(0, 0, 0, 0), map[string]string{"instances_zero_compute_busy": "implausible", "vcpu_underreported": "implausible", "ram_underreported": "implausible"}},
		// 2 vCPU: limit 4 >= 3.2; 6144 MiB: limit 11264 >= 9000.
		{"plausible", rep(1, 2, 6144, 0), map[string]string{"instances_zero_compute_busy": "ok", "vcpu_underreported": "ok", "ram_underreported": "ok"}},
		// 1 vCPU: limit 2.5 < 3.2.
		{"vcpu under", rep(1, 1, 6144, 0), map[string]string{"vcpu_underreported": "implausible", "ram_underreported": "ok"}},
		// Exactly at the limit is plausible (strictly greater flags): 1.48 vCPU -> 3.22 > 3.2.
		{"at limit", rep(1, 1.48, 6144, 0), map[string]string{"vcpu_underreported": "ok"}},
	}
	for _, tc := range cases {
		got := states(integrity.Evaluate(c, host, tc.r))
		for k, v := range tc.want {
			if got[k] != v {
				t.Errorf("%s: %s = %s, want %s", tc.name, k, got[k], v)
			}
		}
		if got["storage_exceeds_backing"] != integrity.StateNoSignal {
			t.Errorf("%s: storage check without a selector", tc.name)
		}
	}
}

func TestEvaluateNoSignal(t *testing.T) {
	c := cfg()
	// No compute pod: nothing can discriminate, never "ok".
	for _, ck := range integrity.Evaluate(c, integrity.Host{}, rep(0, 0, 0, 0)) {
		if ck.State != integrity.StateNoSignal {
			t.Errorf("%s = %s without any compute pod", ck.Name, ck.State)
		}
	}
	// Metric not reported this window (partial): no signal for that check.
	r := rep(0, 0, 0, 0)
	delete(r.Has, "ram.used")
	if s := states(integrity.Evaluate(c, integrity.Host{ComputePods: 1, CPUCores: 5, MemMiB: 9999}, r)); s["ram_underreported"] != integrity.StateNoSignal {
		t.Errorf("ram check ran on a missing metric: %v", s)
	}
	// Storage: below and above the backing capacity.
	c.StorageSelector = labels.SelectorFromSet(labels.Set{"application": "cinder"})
	h := integrity.Host{BackingPVCs: 1, BackingGiB: 100}
	if s := states(integrity.Evaluate(c, h, rep(0, 0, 0, 105))); s["storage_exceeds_backing"] != integrity.StateOK {
		t.Errorf("105 of 100 GiB within 10%%: %v", s)
	}
	if s := states(integrity.Evaluate(c, h, rep(0, 0, 0, 111))); s["storage_exceeds_backing"] != integrity.StateImplausible {
		t.Errorf("111 of 100 GiB: %v", s)
	}
}

// metricsReader serves PodMetrics like metrics-server, everything else from the fake client.
type metricsReader struct {
	client.Reader
	items []unstructured.Unstructured
}

func (m metricsReader) List(ctx context.Context, l client.ObjectList, opts ...client.ListOption) error {
	if ul, ok := l.(*unstructured.UnstructuredList); ok && ul.GetKind() == "PodMetricsList" {
		ul.Items = m.items
		return nil
	}
	return m.Reader.List(ctx, l, opts...)
}

func podMetrics(name, cpu, mem string) unstructured.Unstructured {
	u := unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "metrics.k8s.io/v1beta1", "kind": "PodMetrics",
		"metadata":   map[string]any{"name": name, "namespace": "tenant-bob"},
		"containers": []any{map[string]any{"name": "c", "usage": map[string]any{"cpu": cpu, "memory": mem}}},
	}}
	return u
}

func TestGatherPrefersMeasuredUsage(t *testing.T) {
	pod := func(name string, lbl map[string]string, phase corev1.PodPhase) *corev1.Pod {
		l := map[string]string{integrity.ManagedByLabel: "bobvc"}
		for k, v := range lbl {
			l[k] = v
		}
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenant-bob", Labels: l},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
				corev1.ResourceCPU: resource.MustParse("100m"), corev1.ResourceMemory: resource.MustParse("128Mi")}}}}},
			Status: corev1.PodStatus{Phase: phase}}
	}
	pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "data-x-openstack-x-bobvc", Namespace: "tenant-bob",
		Labels: map[string]string{integrity.ManagedByLabel: "bobvc", "application": "cinder"}},
		Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound, Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("20Gi")}}}
	k := fake.NewClientBuilder().WithObjects(
		pod("nova-compute-x", map[string]string{"application": "nova", "component": "compute"}, corev1.PodRunning),
		pod("libvirt-x", map[string]string{"application": "libvirt"}, corev1.PodRunning),
		pod("keystone-x", map[string]string{"application": "keystone"}, corev1.PodRunning),
		pod("old-compute-x", map[string]string{"application": "nova", "component": "compute"}, corev1.PodSucceeded),
		pvc,
	).Build()
	r := metricsReader{Reader: k, items: []unstructured.Unstructured{
		podMetrics("nova-compute-x", "1500m", "1Gi"), podMetrics("libvirt-x", "500000000n", "512Mi"), podMetrics("keystone-x", "9", "9Gi"),
	}}
	c := cfg()
	c.StorageSelector = labels.SelectorFromSet(labels.Set{"application": "cinder"})
	h, err := integrity.Gather(context.Background(), r, "tenant-bob", "bobvc", c)
	if err != nil {
		t.Fatal(err)
	}
	if h.ComputePods != 2 || h.Source != "usage" || h.CPUCores != 2 || h.MemMiB != 1536 {
		t.Fatalf("usage: %+v", h)
	}
	if h.CPURequestCores != 0.2 || h.BackingGiB != 20 || h.BackingPVCs != 1 {
		t.Fatalf("requests/pvc: %+v", h)
	}
	// metrics-server absent: falls back to requests, says so.
	h, err = integrity.Gather(context.Background(), k, "tenant-bob", "bobvc", c)
	if err != nil {
		t.Fatal(err)
	}
	if h.Source != "requests" || h.CPUCores != 0.2 || h.MetricsError == "" {
		t.Fatalf("fallback: %+v", h)
	}
}
