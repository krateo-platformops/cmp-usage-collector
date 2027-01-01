package childreader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// TenantUserLabel is the tenant identity on the namespace of a composition: nothing read from
// inside a child decides a tenant.
const TenantUserLabel = "krateo.io/tenant-user"

// MeterDefinitionGVR is where showback publishes the meter definitions.
var MeterDefinitionGVR = schema.GroupVersionResource{Group: "showback.krateo.io", Version: "v1alpha1", Resource: "meterdefinitions"}

// KubeParent is the Parent over client-go interfaces (real or fake). Every call is a read, but SetMeterStatus.
type KubeParent struct {
	CS   kubernetes.Interface
	Dyn  dynamic.Interface
	Disc discovery.DiscoveryInterface
	// Kind is the composition kind that publishes status.childAccess (default SelfserviceKrateo).
	Kind string
	// RecordsNamespace holds the blueprint records (default blueprintindex.Namespace).
	RecordsNamespace string
	// RecordsOff: the records are not read at all (no right, no namespace needed); no Kind is then known.
	RecordsOff bool
	// SpecFields are the composition spec fields kept on a Child (see SpecFields).
	SpecFields []string
	// TagKeysFrom is the published list of tag keys (order tags on), else nil.
	TagKeysFrom *TagKeysRef
}

func (p *KubeParent) kind() string {
	if p.Kind != "" {
		return p.Kind
	}
	return "SelfserviceKrateo"
}

func (p *KubeParent) recordsNS() string {
	if p.RecordsNamespace != "" {
		return p.RecordsNamespace
	}
	return blueprintindex.Namespace
}

// ErrCompositionKindNotServed: discovery found no served version of the composition kind.
var ErrCompositionKindNotServed = errors.New("composition kind is not served by any version")

// Children implements Parent. It answers only a complete listing: a version that cannot be discovered or listed is an error, never a
// shorter list. The served versions of the composition group are discovered, never
// assumed: the kind is listed in each version that serves it and the answers are merged by UID,
// preferring the version in which status.childAccess is present (an older schema version may
// prune it).
func (p *KubeParent) Children(ctx context.Context) ([]Child, []string, error) {
	groups, err := p.Disc.ServerGroups()
	if err != nil {
		return nil, nil, fmt.Errorf("discovery: %w", err)
	}
	var gvrs []schema.GroupVersionResource
	for _, g := range groups.Groups {
		if g.Name != CompositionGroup {
			continue
		}
		for _, v := range g.Versions {
			l, err := p.Disc.ServerResourcesForGroupVersion(v.GroupVersion)
			if err != nil {
				// A version that cannot be discovered may hold children: the listing is not complete.
				return nil, nil, fmt.Errorf("discovery of %s: %w", v.GroupVersion, err)
			}
			for _, r := range l.APIResources {
				if r.Kind == p.kind() && r.Namespaced {
					gvrs = append(gvrs, schema.GroupVersionResource{Group: g.Name, Version: v.Version, Resource: r.Name})
					break
				}
			}
		}
	}
	if len(gvrs) == 0 {
		// No served version found: the kind may be mid-roll (a CRD rewrite), so "no children" cannot be told from "not served". An error
		// keeps the known children and posts no roster; an empty roster is only a kind that is served and listed with zero items.
		return nil, nil, ErrCompositionKindNotServed
	}
	tenants, err := p.tenantNamespaces(ctx)
	if err != nil {
		return nil, nil, err
	}
	byUID := map[string]Child{}
	unlabelled := map[string]bool{}
	for _, gvr := range gvrs {
		var items []unstructured.Unstructured
		opts := metav1.ListOptions{Limit: pageSize}
		var lerr error
		for {
			l, err := p.Dyn.Resource(gvr).List(ctx, opts)
			if err != nil {
				lerr = err
				break
			}
			items = append(items, l.Items...)
			if l.GetContinue() == "" {
				break
			}
			opts.Continue = l.GetContinue()
		}
		if lerr != nil {
			// A version that cannot be listed may hold children: a partial listing is a failed one (the reader keeps the known children
			// and posts no roster).
			return nil, nil, fmt.Errorf("list %s (%s): %w", p.kind(), gvr.Version, lerr)
		}
		for i := range items {
			c, ok := parseChild(&items[i], tenants)
			if !ok {
				unlabelled[string(items[i].GetUID())] = true
				continue
			}
			if prev, seen := byUID[c.UID]; seen && (prev.Access != nil || c.Access == nil) {
				continue
			}
			c.Fields = specValues(&items[i], p.SpecFields)
			byUID[c.UID] = c
		}
	}
	out := make([]Child, 0, len(byUID))
	for _, c := range byUID {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].UID < out[j].UID })
	var un []string
	for uid := range unlabelled {
		if _, labelled := byUID[uid]; !labelled {
			un = append(un, uid)
		}
	}
	sort.Strings(un)
	return out, un, nil
}

func (p *KubeParent) tenantNamespaces(ctx context.Context) (map[string]string, error) {
	l, err := p.CS.CoreV1().Namespaces().List(ctx, metav1.ListOptions{LabelSelector: TenantUserLabel})
	if err != nil {
		return nil, fmt.Errorf("list namespaces: %w", err)
	}
	out := map[string]string{}
	for _, ns := range l.Items {
		if v := ns.Labels[TenantUserLabel]; v != "" {
			out[ns.Name] = v
		}
	}
	return out, nil
}

// specValues reads the named string fields of a composition's spec.
func specValues(u *unstructured.Unstructured, paths []string) map[string]string {
	if len(paths) == 0 {
		return nil
	}
	out := map[string]string{}
	for _, path := range paths {
		if v, ok, err := unstructured.NestedString(u.Object, append([]string{"spec"}, strings.Split(path, ".")...)...); ok && err == nil {
			out[path] = v
		}
	}
	return out
}

// parseChild reads one composition. ok is false when its namespace carries no tenant label: such
// a composition has no tenant to report under.
func parseChild(u *unstructured.Unstructured, tenants map[string]string) (Child, bool) {
	tenant := tenants[u.GetNamespace()]
	if tenant == "" {
		return Child{}, false
	}
	c := Child{UID: string(u.GetUID()), Name: u.GetName(), Namespace: u.GetNamespace(), Tenant: tenant,
		APIVersion: u.GetAPIVersion(), Kind: u.GetKind(), Created: u.GetCreationTimestamp().UTC()}
	if dt := u.GetDeletionTimestamp(); dt != nil {
		t := dt.UTC()
		c.Deleting = &t
	}
	ca, ok, _ := unstructured.NestedMap(u.Object, "status", "childAccess")
	if !ok {
		return c, true
	}
	if v, _ := ca["version"].(string); v != "v1" {
		return c, true
	}
	sr, _ := ca["secretRef"].(map[string]any)
	name, _ := sr["name"].(string)
	key, _ := sr["key"].(string)
	if name == "" || key == "" {
		return c, true
	}
	access := &ChildAccess{Version: "v1", SecretRef: SecretRef{Name: name, Key: key}}
	access.Identity, _ = ca["identity"].(string)
	if s, _ := ca["observedAt"].(string); s != "" {
		if t, err := time.Parse(time.RFC3339, s); err == nil {
			access.ObservedAt = t
		}
	}
	c.Access = access
	return c, true
}

// MeterDefinitions implements Parent. A cluster without the CRD has no definitions.
func (p *KubeParent) MeterDefinitions(ctx context.Context) ([]MeterDefinition, int, error) {
	var items []unstructured.Unstructured
	opts := metav1.ListOptions{Limit: pageSize}
	for {
		l, err := p.Dyn.Resource(MeterDefinitionGVR).List(ctx, opts)
		if err != nil {
			if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
				return nil, 0, nil
			}
			return nil, 0, fmt.Errorf("list meterdefinitions: %w", err)
		}
		items = append(items, l.Items...)
		if l.GetContinue() == "" {
			break
		}
		opts.Continue = l.GetContinue()
	}
	var defs []MeterDefinition
	invalid := 0
	for i := range items {
		d, err := ParseMeterDefinition(&items[i])
		if err != nil {
			invalid++
			continue
		}
		defs = append(defs, d)
	}
	sort.Slice(defs, func(i, j int) bool { return defs[i].Name < defs[j].Name })
	return defs, invalid, nil
}

// SetMeterStatus implements Parent: a JSON merge patch on the status subresource whose body names
// the two counts and nothing else, so showback's conditions are never touched.
func (p *KubeParent) SetMeterStatus(ctx context.Context, name string, childrenWatched, objectsObserved int) error {
	body, err := json.Marshal(map[string]any{"status": map[string]any{
		"childrenWatched": childrenWatched, "objectsObserved": objectsObserved}})
	if err != nil {
		return err
	}
	_, err = p.Dyn.Resource(MeterDefinitionGVR).Patch(ctx, name, types.MergePatchType, body, metav1.PatchOptions{}, "status")
	return err
}

// KindMap implements Parent.
func (p *KubeParent) KindMap(ctx context.Context) (map[string]KindEntry, []string, error) {
	if p.RecordsOff {
		return map[string]KindEntry{}, nil, nil
	}
	l, err := p.CS.CoreV1().ConfigMaps(p.recordsNS()).List(ctx, metav1.ListOptions{})
	if err != nil {
		return nil, nil, fmt.Errorf("list blueprint records: %w", err)
	}
	out := map[string]KindEntry{}
	for kind, e := range blueprintindex.BuildKindMap(l.Items) {
		out[kind] = KindEntry{Blueprint: e.Blueprint, Adapter: e.Metering == blueprintindex.ModeAdapter}
	}
	return out, blueprintindex.UnreadableRecords(l.Items), nil
}

// Kubeconfig implements Parent: a get of one Secret by name (the collector holds `get` on these
// Secrets by resourceNames in the tenant namespace, never a list or a watch).
func (p *KubeParent) Kubeconfig(ctx context.Context, namespace string, ref SecretRef) ([]byte, error) {
	s, err := p.CS.CoreV1().Secrets(namespace).Get(ctx, ref.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, noCred("secret %s/%s not found", namespace, ref.Name)
		}
		if apierrors.IsForbidden(err) {
			return nil, noCred("secret %s/%s is not readable by the collector", namespace, ref.Name)
		}
		return nil, fmt.Errorf("read secret %s/%s: %w", namespace, ref.Name, err)
	}
	b := s.Data[ref.Key]
	if len(b) == 0 {
		return nil, noCred("secret %s/%s has no key %q", namespace, ref.Name, ref.Key)
	}
	return b, nil
}

// LimitRangeDefaults implements LimitRangeReader: the container defaultRequest of the LimitRanges of one namespace of the parent. A
// namespace with no LimitRange is an answer (nothing to apply); a refused or failed read is an error and is never read as "none".
func (p *KubeParent) LimitRangeDefaults(ctx context.Context, namespace string) (RequestDefaults, error) {
	var all []corev1.LimitRange
	opts := metav1.ListOptions{Limit: 500}
	for {
		l, err := p.CS.CoreV1().LimitRanges(namespace).List(ctx, opts)
		if err != nil {
			return RequestDefaults{}, err
		}
		all = append(all, l.Items...)
		if l.Continue == "" {
			break
		}
		opts.Continue = l.Continue
	}
	return DefaultsFromLimitRanges(all), nil
}
