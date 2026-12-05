package hostmeter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// Kube is the Cluster backed by a Kubernetes API client. Every call is a read.
type Kube struct {
	Reader         client.Reader
	Clientset      kubernetes.Interface
	IndexNamespace string
	// RolloutNamespace and RolloutName locate the blueprint rollout ConfigMap.
	RolloutNamespace, RolloutName string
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

// summary is the part of the kubelet's /stats/summary the meter reads.
type summary struct {
	Pods []struct {
		PodRef struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"podRef"`
		Containers []struct {
			Name      string    `json:"name"`
			StartTime time.Time `json:"startTime"`
			CPU       struct {
				UsageCoreNanoSeconds *uint64 `json:"usageCoreNanoSeconds"`
			} `json:"cpu"`
			Memory struct {
				WorkingSetBytes *uint64 `json:"workingSetBytes"`
			} `json:"memory"`
		} `json:"containers"`
	} `json:"pods"`
}

// Summary reads every node's kubelet stats through the API server's node proxy
// (nodes/proxy get). A node that cannot be read is reported in the error; the others still
// answer.
func (k *Kube) Summary(ctx context.Context) (map[string]map[string]ContainerStat, error) {
	var nodes corev1.NodeList
	if err := k.Reader.List(ctx, &nodes); err != nil {
		return nil, err
	}
	out := map[string]map[string]ContainerStat{}
	var errs []error
	for _, n := range nodes.Items {
		raw, err := k.Clientset.CoreV1().RESTClient().Get().Resource("nodes").Name(n.Name).SubResource("proxy", "stats", "summary").DoRaw(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf("node %s: %w", n.Name, err))
			continue
		}
		var sm summary
		if err := json.Unmarshal(raw, &sm); err != nil {
			errs = append(errs, fmt.Errorf("node %s: %w", n.Name, err))
			continue
		}
		for _, p := range sm.Pods {
			m := map[string]ContainerStat{}
			for _, c := range p.Containers {
				if c.CPU.UsageCoreNanoSeconds == nil {
					continue
				}
				st := ContainerStat{Start: c.StartTime.UTC(), CPUNanos: *c.CPU.UsageCoreNanoSeconds}
				if c.Memory.WorkingSetBytes != nil {
					st.MemBytes = float64(*c.Memory.WorkingSetBytes)
				}
				m[c.Name] = st
			}
			out[p.PodRef.Namespace+"/"+p.PodRef.Name] = m
		}
	}
	return out, errors.Join(errs...)
}

// Grants reads the blueprint rollout ConfigMap. Absent means nothing is rolled out to anyone.
func (k *Kube) Grants(ctx context.Context) (*Grants, error) {
	var cm corev1.ConfigMap
	if err := k.Reader.Get(ctx, client.ObjectKey{Namespace: k.RolloutNamespace, Name: k.RolloutName}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return ParseGrants(nil), nil
		}
		return nil, err
	}
	return ParseGrants(cm.Data), nil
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
