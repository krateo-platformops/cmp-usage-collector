package childreader

import (
	"context"
	"errors"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

const (
	// CompositionGroup is the API group of the composition kinds, in the child and on the parent.
	CompositionGroup = "composition.krateo.io"
	pageSize         = 500
	discoveryTTL     = 10 * time.Minute
)

// KubeOpener opens a ChildAPI over client-go.
type KubeOpener struct {
	Timeout time.Duration
	QPS     float32
	Burst   int
}

// Open implements Opener. The kubeconfig is parsed into a client and not kept.
func (o KubeOpener) Open(kubeconfig []byte) (ChildAPI, error) {
	cfg, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	if err != nil {
		return nil, &Failure{Class: showback.StatusMissingAccess, Detail: "the kubeconfig does not parse"}
	}
	cfg.Timeout = o.Timeout
	cfg.UserAgent = "cmp-usage-collector/child-reader"
	if o.QPS > 0 {
		cfg.QPS, cfg.Burst = o.QPS, o.Burst
	}
	cs, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		return nil, &Failure{Class: showback.StatusUnreachable, Detail: "cannot build the client"}
	}
	dc, err := dynamic.NewForConfig(rest.CopyConfig(cfg))
	if err != nil {
		return nil, &Failure{Class: showback.StatusUnreachable, Detail: "cannot build the client"}
	}
	return NewKubeChild(cs, dc, cs.Discovery()), nil
}

// KubeChild is the ChildAPI over client-go interfaces (real or fake).
type KubeChild struct {
	cs   kubernetes.Interface
	dyn  dynamic.Interface
	disc discovery.DiscoveryInterface

	mu       sync.Mutex
	groups   *metav1.APIGroupList
	groupsAt time.Time
	gvRes    map[string][]metav1.APIResource
	failed   map[string]bool // group versions whose discovery failed
}

// NewKubeChild wraps the clients.
func NewKubeChild(cs kubernetes.Interface, dyn dynamic.Interface, disc discovery.DiscoveryInterface) *KubeChild {
	return &KubeChild{cs: cs, dyn: dyn, disc: disc}
}

// served is one resource of one group version.
type served struct {
	gv       schema.GroupVersion
	res      metav1.APIResource
	listable bool
}

// resources returns the resources of every version of group, in the server's priority order.
// incomplete is true when discovery of the group (or of one of its versions) failed.
func (k *KubeChild) resources(group string) (out []served, incomplete bool, err error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.groups == nil || time.Since(k.groupsAt) > discoveryTTL {
		g, err := k.disc.ServerGroups()
		if err != nil {
			return nil, false, err
		}
		k.groups, k.groupsAt = g, time.Now()
		k.gvRes, k.failed = map[string][]metav1.APIResource{}, map[string]bool{}
	}
	for _, g := range k.groups.Groups {
		if g.Name != group {
			continue
		}
		for _, v := range g.Versions {
			gv := schema.GroupVersion{Group: group, Version: v.Version}
			rs, ok := k.gvRes[v.GroupVersion]
			if !ok && !k.failed[v.GroupVersion] {
				l, err := k.disc.ServerResourcesForGroupVersion(v.GroupVersion)
				if err != nil {
					k.failed[v.GroupVersion] = true
				} else {
					rs = l.APIResources
					k.gvRes[v.GroupVersion] = rs
				}
			}
			if k.failed[v.GroupVersion] {
				incomplete = true
				continue
			}
			for _, r := range rs {
				if strings.Contains(r.Name, "/") {
					continue
				}
				listable := false
				for _, verb := range r.Verbs {
					listable = listable || verb == "list"
				}
				out = append(out, served{gv: gv, res: r, listable: listable})
			}
		}
	}
	return out, incomplete, nil
}

func (k *KubeChild) forget() {
	k.mu.Lock()
	k.groups = nil
	k.mu.Unlock()
}

func (k *KubeChild) listUnstructured(ctx context.Context, gvr schema.GroupVersionResource) ([]unstructured.Unstructured, error) {
	var out []unstructured.Unstructured
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		l, err := k.dyn.Resource(gvr).List(ctx, opts)
		if err != nil {
			return nil, err
		}
		out = append(out, l.Items...)
		if l.GetContinue() == "" {
			return out, nil
		}
		opts.Continue = l.GetContinue()
	}
}

// Pods implements ChildAPI.
func (k *KubeChild) Pods(ctx context.Context) ([]corev1.Pod, error) {
	var out []corev1.Pod
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		l, err := k.cs.CoreV1().Pods(metav1.NamespaceAll).List(ctx, opts)
		if err != nil {
			return nil, classify(err, "pods")
		}
		out = append(out, l.Items...)
		if l.Continue == "" {
			return out, nil
		}
		opts.Continue = l.Continue
	}
}

// PVCs implements ChildAPI.
func (k *KubeChild) PVCs(ctx context.Context) ([]corev1.PersistentVolumeClaim, error) {
	var out []corev1.PersistentVolumeClaim
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		l, err := k.cs.CoreV1().PersistentVolumeClaims(metav1.NamespaceAll).List(ctx, opts)
		if err != nil {
			return nil, classify(err, "persistentvolumeclaims")
		}
		out = append(out, l.Items...)
		if l.Continue == "" {
			return out, nil
		}
		opts.Continue = l.Continue
	}
}

// Compositions implements ChildAPI. A kind served in several versions is read once, at the
// version the server lists first. A listing that answers NotFound reads a version that is no longer
// served (a kind's older version is dropped on an update): the cached discovery is forgotten and the
// listing is tried once more with a fresh one. Any other error, and a second NotFound, is the failure.
func (k *KubeChild) Compositions(ctx context.Context) ([]unstructured.Unstructured, error) {
	out, err := k.compositionsOnce(ctx)
	var nf *listNotFound
	if errors.As(err, &nf) {
		k.forget()
		if out, err = k.compositionsOnce(ctx); errors.As(err, &nf) {
			return nil, classify(nf.err, nf.what)
		}
	}
	return out, err
}

// listNotFound is a listing that answered NotFound: the version it read is not served (any more).
type listNotFound struct {
	err  error
	what string
}

func (e *listNotFound) Error() string { return e.what + ": " + e.err.Error() }

func (k *KubeChild) compositionsOnce(ctx context.Context) ([]unstructured.Unstructured, error) {
	rs, incomplete, err := k.resources(CompositionGroup)
	if err != nil {
		return nil, classify(err, "discovery")
	}
	if incomplete {
		return nil, &Failure{Class: showback.StatusUnreachable, Detail: "discovery of " + CompositionGroup + " is incomplete"}
	}
	var out []unstructured.Unstructured
	seen := map[string]bool{}
	for _, s := range rs {
		if !s.listable || seen[s.res.Kind] {
			continue
		}
		seen[s.res.Kind] = true
		items, err := k.listUnstructured(ctx, s.gv.WithResource(s.res.Name))
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, &listNotFound{err: err, what: "composition " + s.res.Kind}
			}
			return nil, classify(err, "composition "+s.res.Kind)
		}
		out = append(out, items...)
	}
	return out, nil
}

// Objects implements ChildAPI.
func (k *KubeChild) Objects(ctx context.Context, group, kind string) ([]unstructured.Unstructured, error) {
	rs, incomplete, err := k.resources(group)
	if err != nil {
		return nil, classify(err, "discovery")
	}
	for _, s := range rs {
		if s.res.Kind != kind || !s.listable {
			continue
		}
		items, err := k.listUnstructured(ctx, s.gv.WithResource(s.res.Name))
		if err != nil {
			return nil, classify(err, kind)
		}
		return items, nil
	}
	if incomplete {
		return nil, &Failure{Class: showback.StatusUnreachable, Detail: "discovery of the group of " + kind + " is incomplete"}
	}
	// A freshly installed CRD may be newer than the discovery cache: look again once.
	k.forget()
	return nil, ErrKindNotServed
}

var metricsGVR = schema.GroupVersionResource{Group: "metrics.k8s.io", Version: "v1beta1", Resource: "pods"}

// MetricsServed implements ChildAPI: the pods resource is served in metrics.k8s.io/v1beta1 and
// the identity can list it. It asks the server every time, never the discovery cache: a child that
// starts to serve pod metrics is seen at the next ask.
func (k *KubeChild) MetricsServed(ctx context.Context) bool {
	l, err := k.disc.ServerResourcesForGroupVersion(metricsGVR.GroupVersion().String())
	if err != nil {
		return false
	}
	found := false
	for _, r := range l.APIResources {
		found = found || r.Name == metricsGVR.Resource
	}
	if !found {
		return false
	}
	_, err = k.dyn.Resource(metricsGVR).List(ctx, metav1.ListOptions{Limit: 1})
	return err == nil
}

// PodMetrics implements ChildAPI.
func (k *KubeChild) PodMetrics(ctx context.Context) (map[string]PodUsage, error) {
	items, err := k.listUnstructured(ctx, metricsGVR)
	if err != nil {
		if f := classify(err, "pod metrics"); f.Class == showback.StatusUnreachable {
			return nil, f
		}
		return nil, ErrMetricsNotServed
	}
	return usageOf(items), nil
}

// usageOf reads PodMetrics objects, keyed "<namespace>/<pod>".
func usageOf(items []unstructured.Unstructured) map[string]PodUsage {
	out := make(map[string]PodUsage, len(items))
	for i := range items {
		cs, _, _ := unstructured.NestedSlice(items[i].Object, "containers")
		u := PodUsage{CPU: map[string]float64{}, MemGiB: map[string]float64{}}
		for _, c := range cs {
			cm, _ := c.(map[string]any)
			name, _ := cm["name"].(string)
			usage, _ := cm["usage"].(map[string]any)
			if s, ok := usage["cpu"].(string); ok {
				if q, err := resource.ParseQuantity(s); err == nil {
					u.CPU[name] = q.AsApproximateFloat64()
				}
			}
			if s, ok := usage["memory"].(string); ok {
				if q, err := resource.ParseQuantity(s); err == nil {
					u.MemGiB[name] = q.AsApproximateFloat64() / (1 << 30)
				}
			}
		}
		out[items[i].GetNamespace()+"/"+items[i].GetName()] = u
	}
	return out
}
