package hostmeter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// Kube is the Cluster backed by a Kubernetes API client. Every call is a read.
type Kube struct {
	Reader client.Reader
	// HTTP carries the pod's ServiceAccount token and trusts the cluster CA only (rest.HTTPClientFor).
	// The kubelet's serving certificate is verified against that CA; there is no insecure mode.
	HTTP           *http.Client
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

// SandboxRuns lists the sandbox run namespaces (label krateo.io/sandbox-run-id). One without a
// tenant annotation has no tenant to report under and is not metered.
func (k *Kube) SandboxRuns(ctx context.Context) (map[string]SandboxRun, error) {
	var l corev1.NamespaceList
	if err := k.Reader.List(ctx, &l, client.HasLabels{SandboxRunLabel}); err != nil {
		return nil, err
	}
	out := map[string]SandboxRun{}
	for _, ns := range l.Items {
		if t := ns.Annotations[SandboxTenantAnnotation]; t != "" {
			out[ns.Name] = SandboxRun{Tenant: t, Blueprint: ns.Labels[SandboxBlueprintLabel], Digest: ns.Annotations[ChartDigestAnnotation]}
		}
	}
	return out, nil
}

// Records reads the blueprint records, uncached on every call (like the index and the rollout
// record): the attribution of a run is never decided on a stale approved.digest.
func (k *Kube) Records(ctx context.Context) (map[string]blueprintindex.Record, error) {
	var l corev1.ConfigMapList
	if err := k.Reader.List(ctx, &l, client.InNamespace(k.IndexNamespace)); err != nil {
		return nil, err
	}
	out := map[string]blueprintindex.Record{}
	for i := range l.Items {
		if name, ok := strings.CutPrefix(l.Items[i].Name, blueprintindex.RecordPrefix); ok {
			out[name] = blueprintindex.ParseRecord(&l.Items[i])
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

// kubeletURL is the node's kubelet stats endpoint, on its InternalIP (the address the kubelet's
// serving certificate carries as a SAN), never through the API server's node proxy.
func kubeletURL(n *corev1.Node) (string, error) {
	port := int(n.Status.DaemonEndpoints.KubeletEndpoint.Port)
	if port == 0 {
		port = 10250
	}
	for _, a := range n.Status.Addresses {
		if a.Type == corev1.NodeInternalIP && a.Address != "" {
			return "https://" + net.JoinHostPort(a.Address, strconv.Itoa(port)) + "/stats/summary", nil
		}
	}
	return "", errors.New("node has no InternalIP")
}

// Summary reads every node's kubelet stats directly (https://<InternalIP>:10250/stats/summary;
// the kubelet authorizes /stats/* as nodes/stats get). A node that cannot be read is reported in
// the error; the others still answer.
func (k *Kube) Summary(ctx context.Context) (map[string]map[string]ContainerStat, error) {
	var nodes corev1.NodeList
	if err := k.Reader.List(ctx, &nodes); err != nil {
		return nil, err
	}
	out := map[string]map[string]ContainerStat{}
	var errs []error
	for i := range nodes.Items {
		n := &nodes.Items[i]
		raw, err := k.fetch(ctx, n)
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

// TenantClaims reads every tenant claim ConfigMap, uncached. An entry that does not decode fails
// the read: attributing from a partial claim table could move a tenant's bill.
func (k *Kube) TenantClaims(ctx context.Context) (*blueprintindex.ClaimSet, error) {
	var l corev1.ConfigMapList
	if err := k.Reader.List(ctx, &l, client.InNamespace(k.IndexNamespace), client.MatchingLabels{blueprintindex.LabelTenantIndex: "true"}); err != nil {
		return nil, err
	}
	cs, bad := blueprintindex.BuildClaims(l.Items)
	if len(bad) > 0 {
		return nil, fmt.Errorf("tenant claim entries do not decode (refusing to attribute from a partial table): %v", bad)
	}
	return cs, nil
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

func (k *Kube) fetch(ctx context.Context, n *corev1.Node) ([]byte, error) {
	u, err := kubeletURL(n)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := k.HTTP.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("kubelet answered %s", resp.Status)
	}
	return io.ReadAll(io.LimitReader(resp.Body, 64<<20))
}
