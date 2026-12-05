package hostmeter

import (
	"context"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

var podMetricsGVK = schema.GroupVersionKind{Group: "metrics.k8s.io", Version: "v1beta1", Kind: "PodMetricsList"}

// Kube is the Cluster backed by a Kubernetes API client. Every call is a read.
type Kube struct {
	Reader         client.Reader
	IndexNamespace string
}

// TenantNamespaces lists the namespaces that carry krateo.io/tenant-user.
func (k *Kube) TenantNamespaces(ctx context.Context) (map[string]string, error) {
	var l corev1.NamespaceList
	if err := k.Reader.List(ctx, &l, client.HasLabels{TenantUserLabel}); err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, ns := range l.Items {
		if v := ns.Labels[TenantUserLabel]; v != "" {
			out[ns.Name] = v
		}
	}
	return out, nil
}

// Pods lists the pods of the namespaces.
func (k *Kube) Pods(ctx context.Context, namespaces []string) ([]corev1.Pod, error) {
	var out []corev1.Pod
	for _, ns := range namespaces {
		var l corev1.PodList
		if err := k.Reader.List(ctx, &l, client.InNamespace(ns)); err != nil {
			return nil, fmt.Errorf("namespace %s: %w", ns, err)
		}
		out = append(out, l.Items...)
	}
	return out, nil
}

// PVCs lists the PersistentVolumeClaims of the namespaces.
func (k *Kube) PVCs(ctx context.Context, namespaces []string) ([]corev1.PersistentVolumeClaim, error) {
	var out []corev1.PersistentVolumeClaim
	for _, ns := range namespaces {
		var l corev1.PersistentVolumeClaimList
		if err := k.Reader.List(ctx, &l, client.InNamespace(ns)); err != nil {
			return nil, fmt.Errorf("namespace %s: %w", ns, err)
		}
		out = append(out, l.Items...)
	}
	return out, nil
}

// PodMetrics reads metrics.k8s.io pod metrics of the namespaces.
func (k *Kube) PodMetrics(ctx context.Context, namespaces []string) (map[string]map[string]Usage, error) {
	out := map[string]map[string]Usage{}
	for _, ns := range namespaces {
		pm := &unstructured.UnstructuredList{}
		pm.SetGroupVersionKind(podMetricsGVK)
		if err := k.Reader.List(ctx, pm, client.InNamespace(ns)); err != nil {
			return nil, fmt.Errorf("metrics.k8s.io namespace %s: %w", ns, err)
		}
		for _, it := range pm.Items {
			cs, _, _ := unstructured.NestedSlice(it.Object, "containers")
			m := map[string]Usage{}
			for _, c := range cs {
				cm, ok := c.(map[string]any)
				if !ok {
					continue
				}
				name, _ := cm["name"].(string)
				u, _ := cm["usage"].(map[string]any)
				var us Usage
				if s, ok := u["cpu"].(string); ok {
					if q, err := resource.ParseQuantity(s); err == nil {
						us.CPUCores = q.AsApproximateFloat64()
					}
				}
				if s, ok := u["memory"].(string); ok {
					if q, err := resource.ParseQuantity(s); err == nil {
						us.MemBytes = float64(q.Value())
					}
				}
				m[name] = us
			}
			out[ns+"/"+it.GetName()] = m
		}
	}
	return out, nil
}

// Index reads every blueprint image ConfigMap.
func (k *Kube) Index(ctx context.Context) (*blueprintindex.Index, error) {
	var l corev1.ConfigMapList
	if err := k.Reader.List(ctx, &l, client.InNamespace(k.IndexNamespace), client.MatchingLabels{blueprintindex.LabelIndex: "true"}); err != nil {
		return nil, err
	}
	ix, bad := blueprintindex.Build(l.Items)
	if len(bad) > 0 {
		return nil, fmt.Errorf("index entries do not decode (refusing to attribute from a partial index): %v", bad)
	}
	return ix, nil
}
