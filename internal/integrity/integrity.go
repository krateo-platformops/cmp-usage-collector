// Package integrity cross-checks what a child's OpenStack reports against what the HOST cluster
// sees that child use, which the tenant cannot alter: the measured CPU and memory of the child's
// synced compute pods (metrics.k8s.io, i.e. metrics-server reading the kubelets), their
// requests when no measurement is available, and the capacity of the child's PersistentVolumeClaims
// as bound on the host.
//
// It flags implausible ratios (docs/design.md, "Integrity cross-check"). A flag is a signal for
// a platform admin, never a billing change: nothing here alters a usage record.
package integrity

import (
	"context"
	"fmt"
	"math"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ManagedByLabel is vcluster's marker on synced host objects.
const ManagedByLabel = "vcluster.loft.sh/managed-by"

// Config holds the thresholds. Every one is a chart value (integrity.*).
type Config struct {
	// ComputeSelectors select the child's compute pods by their (synced) labels; a pod matching
	// any of them counts. OpenStack-Helm: nova-compute (application=nova,component=compute) and
	// libvirt (application=libvirt).
	ComputeSelectors []labels.Selector
	// StorageSelector selects the PVCs that back the child's block storage. nil disables the
	// storage check (PVC capacity of everything a child runs says nothing about Cinder).
	StorageSelector labels.Selector

	// instances_zero_compute_busy: OpenStack reports 0 instances while the compute pods burn at
	// least BusyCores.
	BusyCores float64
	// vcpu_underreported: host CPU > vcpu.used x CPURatio + CPUSlackCores.
	CPURatio, CPUSlackCores float64
	// ram_underreported: host memory > ram.used x MemRatio + MemSlackMiB.
	MemRatio, MemSlackMiB float64
	// storage_exceeds_backing: storage.used > backing PVC capacity x (1 + StorageTolerance).
	StorageTolerance float64
	// ConsecutiveWindows: a check is FLAGGED only after this many consecutive implausible windows.
	ConsecutiveWindows int
}

// Host is what the host cluster sees of one child.
type Host struct {
	ComputePods int `json:"computePods"`
	// Source of CPU/memory: "usage" (metrics.k8s.io) or "requests" (pod spec; tenant-written,
	// a lower bound at best) or "" (no compute pod).
	Source          string  `json:"source"`
	CPUCores        float64 `json:"cpuCores"`
	MemMiB          float64 `json:"memMiB"`
	CPURequestCores float64 `json:"cpuRequestCores"`
	MemRequestMiB   float64 `json:"memRequestMiB"`
	MetricsError    string  `json:"metricsError,omitempty"`
	BackingPVCs     int     `json:"backingPVCs"`
	BackingGiB      float64 `json:"backingGiB"`
}

// Reported is what the child's OpenStack reported for the window (sums over projects).
type Reported struct {
	Instances, VCPU, RAMMiB, StorageGiB float64
	Has                                 map[string]bool // metric -> at least one sample
}

// States of a check in one window.
const (
	StateOK          = "ok"
	StateImplausible = "implausible"
	StateNoSignal    = "no_signal"
)

// Check is one check's verdict for one window.
type Check struct {
	Name     string  `json:"name"`
	State    string  `json:"state"`
	Host     float64 `json:"host"`
	Reported float64 `json:"reported"`
	Limit    float64 `json:"limit"`
	Detail   string  `json:"detail"`
}

var podMetricsGVK = schema.GroupVersionKind{Group: "metrics.k8s.io", Version: "v1beta1", Kind: "PodMetricsList"}

// Gather reads the host-side signals of one child. r should be uncached (pods and PVCs of one
// namespace, once per window).
func Gather(ctx context.Context, r client.Reader, hostNS, vcluster string, cfg Config) (Host, error) {
	var h Host
	var pods corev1.PodList
	if err := r.List(ctx, &pods, client.InNamespace(hostNS), client.MatchingLabels{ManagedByLabel: vcluster}); err != nil {
		return h, fmt.Errorf("list pods: %w", err)
	}
	compute := map[string]bool{}
	for _, p := range pods.Items {
		if p.Status.Phase != corev1.PodRunning {
			continue
		}
		set := labels.Set(p.Labels)
		match := false
		for _, s := range cfg.ComputeSelectors {
			if s.Matches(set) {
				match = true
			}
		}
		if !match {
			continue
		}
		compute[p.Name] = true
		for _, c := range p.Spec.Containers {
			h.CPURequestCores += c.Resources.Requests.Cpu().AsApproximateFloat64()
			h.MemRequestMiB += float64(c.Resources.Requests.Memory().Value()) / (1 << 20)
		}
	}
	h.ComputePods = len(compute)
	if h.ComputePods > 0 {
		h.Source = "requests"
		h.CPUCores, h.MemMiB = h.CPURequestCores, h.MemRequestMiB
		pm := &unstructured.UnstructuredList{}
		pm.SetGroupVersionKind(podMetricsGVK)
		if err := r.List(ctx, pm, client.InNamespace(hostNS)); err != nil {
			h.MetricsError = metricsErr(err)
		} else {
			var cpu, mem float64
			seen := 0
			for _, it := range pm.Items {
				if !compute[it.GetName()] {
					continue
				}
				seen++
				cs, _, _ := unstructured.NestedSlice(it.Object, "containers")
				for _, c := range cs {
					cm, _ := c.(map[string]any)
					usage, _ := cm["usage"].(map[string]any)
					if q, err := resource.ParseQuantity(fmt.Sprint(usage["cpu"])); err == nil {
						cpu += q.AsApproximateFloat64()
					}
					if q, err := resource.ParseQuantity(fmt.Sprint(usage["memory"])); err == nil {
						mem += float64(q.Value()) / (1 << 20)
					}
				}
			}
			if seen > 0 {
				h.Source, h.CPUCores, h.MemMiB = "usage", cpu, mem
			} else {
				h.MetricsError = "metrics.k8s.io has no sample for the compute pods yet"
			}
		}
	}
	if cfg.StorageSelector != nil {
		var pvcs corev1.PersistentVolumeClaimList
		if err := r.List(ctx, &pvcs, client.InNamespace(hostNS), client.MatchingLabels{ManagedByLabel: vcluster}); err != nil {
			return h, fmt.Errorf("list persistentvolumeclaims: %w", err)
		}
		for _, p := range pvcs.Items {
			if p.Status.Phase != corev1.ClaimBound || !cfg.StorageSelector.Matches(labels.Set(p.Labels)) {
				continue
			}
			if q, ok := p.Status.Capacity[corev1.ResourceStorage]; ok {
				h.BackingPVCs++
				h.BackingGiB += float64(q.Value()) / (1 << 30)
			}
		}
	}
	return h, nil
}

func metricsErr(err error) string {
	if meta.IsNoMatchError(err) {
		return "metrics.k8s.io is not served (metrics-server not installed)"
	}
	return "metrics.k8s.io: " + err.Error()
}

// Evaluate applies the checks to one window.
func Evaluate(cfg Config, h Host, rep Reported) []Check {
	noCompute := h.ComputePods == 0
	need := func(name string, metrics ...string) (Check, bool) {
		c := Check{Name: name, State: StateNoSignal}
		if noCompute && name != "storage_exceeds_backing" {
			c.Detail = "no compute pod of this child matched integrity.computeSelectors on the host"
			return c, false
		}
		for _, m := range metrics {
			if !rep.Has[m] {
				c.Detail = "OpenStack did not report " + m + " this window"
				return c, false
			}
		}
		return c, true
	}
	var out []Check

	if c, ok := need("instances_zero_compute_busy", "instances.count"); ok {
		c.Host, c.Reported, c.Limit = round(h.CPUCores), rep.Instances, cfg.BusyCores
		c.State = StateOK
		c.Detail = fmt.Sprintf("compute pods %s %.2f cores (%s), OpenStack reports %v instances", verb(h), h.CPUCores, h.Source, rep.Instances)
		if rep.Instances == 0 && h.CPUCores >= cfg.BusyCores {
			c.State = StateImplausible
		}
		out = append(out, c)
	} else {
		out = append(out, c)
	}
	if c, ok := need("vcpu_underreported", "vcpu.used"); ok {
		limit := rep.VCPU*cfg.CPURatio + cfg.CPUSlackCores
		c.Host, c.Reported, c.Limit = round(h.CPUCores), rep.VCPU, round(limit)
		c.State = StateOK
		c.Detail = fmt.Sprintf("host %.2f cores (%s) vs vcpu.used %v x %.2f + %.2f", h.CPUCores, h.Source, rep.VCPU, cfg.CPURatio, cfg.CPUSlackCores)
		if h.CPUCores > limit {
			c.State = StateImplausible
		}
		out = append(out, c)
	} else {
		out = append(out, c)
	}
	if c, ok := need("ram_underreported", "ram.used"); ok {
		limit := rep.RAMMiB*cfg.MemRatio + cfg.MemSlackMiB
		c.Host, c.Reported, c.Limit = round(h.MemMiB), rep.RAMMiB, round(limit)
		c.State = StateOK
		c.Detail = fmt.Sprintf("host %.0f MiB (%s) vs ram.used %v MiB x %.2f + %.0f", h.MemMiB, h.Source, rep.RAMMiB, cfg.MemRatio, cfg.MemSlackMiB)
		if h.MemMiB > limit {
			c.State = StateImplausible
		}
		out = append(out, c)
	} else {
		out = append(out, c)
	}
	sc := Check{Name: "storage_exceeds_backing", State: StateNoSignal}
	switch {
	case cfg.StorageSelector == nil:
		sc.Detail = "integrity.storageSelector not set: no PVC is known to back the child's block storage"
	case h.BackingPVCs == 0:
		sc.Detail = "no bound PVC matched integrity.storageSelector"
	case !rep.Has["storage.used"]:
		sc.Detail = "OpenStack did not report storage.used this window"
	default:
		limit := h.BackingGiB * (1 + cfg.StorageTolerance)
		sc.Host, sc.Reported, sc.Limit, sc.State = round(h.BackingGiB), rep.StorageGiB, round(limit), StateOK
		sc.Detail = fmt.Sprintf("storage.used %v GiB vs %.1f GiB of backing PVCs x %.2f", rep.StorageGiB, h.BackingGiB, 1+cfg.StorageTolerance)
		if rep.StorageGiB > limit {
			sc.State = StateImplausible
		}
	}
	return append(out, sc)
}

func verb(h Host) string {
	if h.Source == "usage" {
		return "use"
	}
	return "request"
}

func round(f float64) float64 { return math.Round(f*1000) / 1000 }
