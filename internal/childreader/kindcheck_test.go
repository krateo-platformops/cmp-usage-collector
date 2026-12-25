//go:build kindcheck

package childreader

// A check of the request-default rule against a REAL apiserver (a kind cluster; KUBECONFIG names it). It creates LimitRanges and pods
// that never start (a scheduler that does not exist), reads each pod back with the requests the apiserver stored, and compares them with
// what DefaultsFromLimitRanges + effectiveRequests compute from the LimitRanges the apiserver returns and the pod as it was sent. Run:
//
//	KUBECONFIG=... go test -tags kindcheck -count=1 -v -run TestKindLimitRangeRule ./internal/childreader
//
// Not part of the normal test run (it needs a cluster); the OVH run script runs it on kind.

import (
	"context"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"
)

func kcQty(s string) resource.Quantity { return resource.MustParse(s) }

func kcRL(cpu, mem string) corev1.ResourceList {
	l := corev1.ResourceList{}
	if cpu != "" {
		l[corev1.ResourceCPU] = kcQty(cpu)
	}
	if mem != "" {
		l[corev1.ResourceMemory] = kcQty(mem)
	}
	return l
}

func kcLR(name string, items ...corev1.LimitRangeItem) *corev1.LimitRange {
	return &corev1.LimitRange{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.LimitRangeSpec{Limits: items}}
}

func kcContainer(name string, requests, limits corev1.ResourceList) corev1.Container {
	return corev1.Container{Name: name, Image: "registry.k8s.io/pause:3.9", Resources: corev1.ResourceRequirements{Requests: requests, Limits: limits}}
}

func TestKindLimitRangeRule(t *testing.T) {
	kc := os.Getenv("KUBECONFIG")
	if kc == "" {
		t.Skip("KUBECONFIG not set")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", kc)
	if err != nil {
		t.Fatal(err)
	}
	cs := kubernetes.NewForConfigOrDie(cfg)
	ctx := context.Background()

	type podCase struct {
		name string
		cs   []corev1.Container
	}
	podCases := []podCase{
		{"bare", []corev1.Container{kcContainer("a", nil, nil)}},
		{"cpu-only", []corev1.Container{kcContainer("a", kcRL("200m", ""), nil)}},
		{"mem-only", []corev1.Container{kcContainer("a", kcRL("", "256Mi"), nil)}},
		{"both", []corev1.Container{kcContainer("a", kcRL("200m", "256Mi"), nil)}},
		{"zero", []corev1.Container{kcContainer("a", kcRL("0", "0"), nil)}},
		{"limit-only", []corev1.Container{kcContainer("a", nil, kcRL("300m", "512Mi"))}},
		{"two-containers", []corev1.Container{kcContainer("a", nil, nil), kcContainer("b", kcRL("100m", "128Mi"), nil)}},
	}
	type lrCase struct {
		name string
		// create is the order in which the LimitRanges are created.
		create []*corev1.LimitRange
	}
	lrCases := []lrCase{
		{"one-default-request", []*corev1.LimitRange{kcLR("lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("50m", "64Mi")})}},
		{"default-limit-only", []*corev1.LimitRange{kcLR("lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, Default: kcRL("400m", "512Mi")})}},
		{"default-and-request", []*corev1.LimitRange{kcLR("lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, Default: kcRL("400m", "512Mi"), DefaultRequest: kcRL("50m", "64Mi")})}},
		{"request-cpu-only", []*corev1.LimitRange{kcLR("lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("50m", "")})}},
		{"max-only", []*corev1.LimitRange{kcLR("lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, Max: kcRL("2", "4Gi")})}},
		{"pod-type-only", []*corev1.LimitRange{kcLR("lr", corev1.LimitRangeItem{Type: corev1.LimitTypePod, Max: kcRL("4", "8Gi")})}},
		{"none", nil},
		// Two LimitRanges that give the same resource different defaults: names a and b, created in both orders, with the larger value
		// on either name, so a rule by name, by creation order or by value would give different answers.
		{"two-a-first-small", []*corev1.LimitRange{
			kcLR("a-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("100m", "")}),
			kcLR("b-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("200m", "64Mi")})}},
		{"two-b-created-first-a-small", []*corev1.LimitRange{
			kcLR("b-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("200m", "64Mi")}),
			kcLR("a-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("100m", "")})}},
		{"two-a-large", []*corev1.LimitRange{
			kcLR("a-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("300m", "")}),
			kcLR("b-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("200m", "64Mi")})}},
		{"two-b-created-first-a-large", []*corev1.LimitRange{
			kcLR("b-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("200m", "64Mi")}),
			kcLR("a-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("300m", "")})}},
		{"two-disjoint-resources", []*corev1.LimitRange{
			kcLR("b-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("", "128Mi")}),
			kcLR("a-lr", corev1.LimitRangeItem{Type: corev1.LimitTypeContainer, DefaultRequest: kcRL("75m", "")})}},
	}

	var mismatches int
	var shortCPU, shortMem []float64 // by how many percent the rule is below what the apiserver applied, several LimitRanges only
	pct := func(d, of float64) float64 {
		if of == 0 {
			return 0
		}
		return 100 * d / of
	}
	for li, lc := range lrCases {
		ns := fmt.Sprintf("kc-%d", li)
		if _, err := cs.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		for _, lr := range lc.create {
			if _, err := cs.CoreV1().LimitRanges(ns).Create(ctx, lr, metav1.CreateOptions{}); err != nil {
				t.Fatalf("%s: %v", lc.name, err)
			}
		}
		list, err := cs.CoreV1().LimitRanges(ns).List(ctx, metav1.ListOptions{})
		if err != nil {
			t.Fatal(err)
		}
		def := DefaultsFromLimitRanges(list.Items)
		var order []string
		for _, l := range list.Items {
			order = append(order, l.Name)
		}
		sort.Strings(order)
		t.Logf("LimitRanges %-30s read back %v -> cpu %v (%v) mem %vGiB (%v)", lc.name, order, def.CPU, def.HasCPU, def.MemGiB, def.HasMem)
		for _, pc := range podCases {
			sent := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: pc.name, Namespace: ns}, Spec: corev1.PodSpec{SchedulerName: "kindcheck-never", Containers: pc.cs}}
			// The pod is sent as the collector would find it in the child (a child has no LimitRange of the parent): the apiserver under test
			// is the PARENT, which adds its defaults.
			created, err := cs.CoreV1().Pods(ns).Create(ctx, sent, metav1.CreateOptions{})
			if err != nil {
				if lc.name == "pod-type-only" {
					// A Pod-type maximum makes the apiserver refuse a pod that states no limit: its own answer, not a figure to compare.
					t.Logf("%s/%s: refused by the apiserver as expected: %v", lc.name, pc.name, err)
				} else {
					t.Errorf("%s/%s: create refused: %v", lc.name, pc.name, err)
				}
				continue
			}
			var gotCPU, gotMem float64
			for _, c := range created.Spec.Containers {
				gotCPU += c.Resources.Requests.Cpu().AsApproximateFloat64()
				gotMem += float64(c.Resources.Requests.Memory().Value()) / (1 << 30)
			}
			wantCPU, wantMem, _ := effectiveRequests(sent, def)
			// With several LimitRanges that set the same resource the apiserver applies one of them, not always the same one: the
			// stored figure must lie between the rule (the lowest) and the highest of them.
			hiCPU, hiMem := wantCPU, wantMem
			if strings.HasPrefix(lc.name, "two-") {
				hi := highestDefaults(lc.create)
				hiCPU, hiMem, _ = effectiveRequests(sent, hi)
			}
			if gotCPU < wantCPU-1e-9 || gotCPU > hiCPU+1e-9 || gotMem < wantMem-1e-9 || gotMem > hiMem+1e-9 {
				mismatches++
				t.Errorf("MISMATCH %s / %s: the apiserver stored cpu %v mem %v, the rule gives cpu %v mem %v (highest %v, %v)", lc.name, pc.name, gotCPU, gotMem, wantCPU, wantMem, hiCPU, hiMem)
			} else {
				t.Logf("ok       %-30s %-15s apiserver cpu %v mem %v | rule cpu %v mem %v | rule below the apiserver by cpu %.4g (%.1f%%) mem %.4g (%.1f%%)",
					lc.name, pc.name, gotCPU, gotMem, wantCPU, wantMem, gotCPU-wantCPU, pct(gotCPU-wantCPU, gotCPU), gotMem-wantMem, pct(gotMem-wantMem, gotMem))
				if strings.HasPrefix(lc.name, "two-") {
					shortCPU, shortMem = append(shortCPU, pct(gotCPU-wantCPU, gotCPU)), append(shortMem, pct(gotMem-wantMem, gotMem))
				}
			}
		}
	}
	if len(shortCPU) > 0 {
		maxOf := func(v []float64) (m float64) {
			for _, x := range v {
				if x > m {
					m = x
				}
			}
			return m
		}
		t.Logf("SEVERAL LimitRanges: %d pods; the rule was never above what the apiserver applied; at most %.1f%% below it for cpu, %.1f%% for memory", len(shortCPU), maxOf(shortCPU), maxOf(shortMem))
	}
	if mismatches == 0 {
		t.Logf("all %d pods within the rule (equal with one LimitRange, never above the apiserver with several)", len(lrCases)*len(podCases))
	}
}

// highestDefaults is the highest container defaultRequest per resource among the LimitRanges: the other end of what the apiserver may have applied.
func highestDefaults(lrs []*corev1.LimitRange) RequestDefaults {
	var d RequestDefaults
	for _, lr := range lrs {
		for _, it := range lr.Spec.Limits {
			if it.Type != corev1.LimitTypeContainer {
				continue
			}
			if q, ok := it.DefaultRequest[corev1.ResourceCPU]; ok {
				if v := q.AsApproximateFloat64(); !d.HasCPU || v > d.CPU {
					d.CPU, d.HasCPU = v, true
				}
			}
			if q, ok := it.DefaultRequest[corev1.ResourceMemory]; ok {
				if v := q.AsApproximateFloat64() / (1 << 30); !d.HasMem || v > d.MemGiB {
					d.MemGiB, d.HasMem = v, true
				}
			}
		}
	}
	return d
}
