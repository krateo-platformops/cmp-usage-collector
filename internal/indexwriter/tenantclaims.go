package indexwriter

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"
	"unicode"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/hostmeter"
	"github.com/krateo-platformops/cmp-usage-collector/internal/projectedimages"
)

// CompositionImages reads what a tenant's compositions report running, from the PARENT only
// (package projectedimages). Nothing here opens, or holds a credential for, a child cluster.
type CompositionImages interface {
	Compositions(ctx context.Context, ch discovery.Child, kinds map[string]struct{}) ([]projectedimages.Composition, error)
}

// CompositionIDLabel is the label a composition's pods carry; the vcluster syncer keeps a synced
// pod's labels, so it reaches the host pod in the tenant's namespace.
const (
	CompositionIDLabel    = "krateo.io/composition-id"
	CompositionKindLabel  = "krateo.io/composition-kind"
	CompositionGroupLabel = "krateo.io/composition-group"
)

// obsKey identifies a composition on the host: its id AND its Kind must both match the claim, and
// its group too whenever the claim names one (an empty claimed group is not judged).
func obsKey(id, kind, group string) string { return id + "\x00" + kind + "\x00" + group }

// TenantClaimsWriter records, per tenant, image digests the tenant's own compositions run and the
// global index does not know (an image the tenant chose, such as an overridden digest). The
// composition list is the breakdown projected on the parent (package projectedimages); the tenant
// administers its child, so what it says is only a hint, and the host is the proof. A claim is
// stored only when ALL of these hold:
//
//   - the blueprint is derived from the PARENT's approved records (the composition's Kind, never a
//     label, annotation or name the child supplies), and is host-metered;
//   - the tenant holds that blueprint's grant in the rollout record;
//   - the host kubelet ran that digest in the tenant's own host namespace, in a pod the syncer
//     labelled managed-by that carries THIS composition's krateo.io/composition-id and -kind (a digest the
//     host never saw, or saw only for another composition or another tenant, is inert);
//   - the global index holds nothing for the digest (the global index wins; a shadowed claim is
//     counted and dropped), and the field is not listed in the composition's unrefreshedFields.
//
// A composition whose field is absent says nothing, and an earlier claim is never removed: the
// table is append-only. Nothing here touches the global entries (blueprint-images-*).
type TenantClaimsWriter struct {
	Client client.Client
	Images CompositionImages
	// PlatformBlueprint is the reserved platform entry name: never a claim target.
	PlatformBlueprint string
	// Namespace holds records, index and claims (default blueprintindex.Namespace).
	Namespace                     string
	RolloutNamespace, RolloutName string
	Log                           logr.Logger
	Metrics                       *Metrics
	// Now is the clock (tests).
	Now func() time.Time
}

func (w *TenantClaimsWriter) ns() string {
	if w.Namespace != "" {
		return w.Namespace
	}
	return blueprintindex.Namespace
}

var (
	chartURLRE  = regexp.MustCompile(`^oci://[^ ]+/[^/ ]+$`)
	blueprintRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	// reservedNames are the names the tenant child renders itself; the rollout never appends them.
	reservedNames = map[string]struct{}{"otel-collector-daemonset": {}, "openstack": {}, "krateo-auth-basic": {}}
)

// KindOf is the composition Kind the selfservice rollout gives a blueprint, mirrored from its
// rolloutComponents helper: the CHART name (the last segment of the record's chart.url, not the
// blueprint name), "_" read as "-", split on "-", each part title-cased (Sprig title: the first
// letter of each word upper-cased) and concatenated. ok is false when chart.url is not
// oci://<repo>/<chart>.
func KindOf(chartURL string) (kind string, ok bool) {
	if !chartURLRE.MatchString(chartURL) {
		return "", false
	}
	chart := chartURL[strings.LastIndex(chartURL, "/")+1:]
	for _, part := range strings.Split(strings.ReplaceAll(chart, "_", "-"), "-") {
		kind += title(part)
	}
	return kind, kind != ""
}

// title upper-cases the first letter of each word, as strings.Title does (a word starts after
// anything that is not a letter, digit or underscore).
func title(s string) string {
	prev := ' '
	return strings.Map(func(r rune) rune {
		isSep := !(unicode.IsLetter(prev) || unicode.IsDigit(prev) || prev == '_')
		prev = r
		if isSep {
			return unicode.ToTitle(r)
		}
		return r
	}, s)
}

// kindsOf maps each visible-rule-eligible blueprint's Kind to the blueprint: approved (all four
// approved.* fields as the rollout requires, here the digest), host-metered, a valid name that
// is not a reserved one, and a chart.url the rollout accepts. Two blueprints that yield one Kind
// are both dropped: the Kind would not identify a blueprint.
func (w *TenantClaimsWriter) kindsOf(ctx context.Context) (map[string]string, error) {
	var l corev1.ConfigMapList
	if err := w.Client.List(ctx, &l, client.InNamespace(w.ns())); err != nil {
		return nil, fmt.Errorf("list records: %w", err)
	}
	out := map[string]string{}
	clash := map[string]bool{}
	for i := range l.Items {
		name, ok := strings.CutPrefix(l.Items[i].Name, blueprintindex.RecordPrefix)
		if !ok || (w.PlatformBlueprint != "" && name == w.PlatformBlueprint) || !blueprintRE.MatchString(name) {
			continue
		}
		if _, reserved := reservedNames[name]; reserved {
			continue
		}
		rec := blueprintindex.ParseRecord(&l.Items[i])
		if rec.Approved == "" || rec.Metering != blueprintindex.ModeHost {
			continue
		}
		k, ok := KindOf(strings.TrimSpace(l.Items[i].Data["chart.url"]))
		if !ok {
			continue
		}
		if prev, dup := out[k]; dup && prev != name {
			clash[k] = true
		}
		out[k] = name
	}
	for k := range clash {
		delete(out, k)
	}
	return out, nil
}

func (w *TenantClaimsWriter) index(ctx context.Context) (*blueprintindex.Index, error) {
	var l corev1.ConfigMapList
	if err := w.Client.List(ctx, &l, client.InNamespace(w.ns()), client.MatchingLabels{blueprintindex.LabelIndex: "true"}); err != nil {
		return nil, fmt.Errorf("list index: %w", err)
	}
	ix, bad := blueprintindex.Build(l.Items)
	if len(bad) > 0 {
		// The "global wins" check needs the whole index.
		return nil, fmt.Errorf("index entries do not decode: %v", bad)
	}
	return ix, nil
}

func (w *TenantClaimsWriter) grants(ctx context.Context) (*hostmeter.Grants, error) {
	var cm corev1.ConfigMap
	if err := w.Client.Get(ctx, client.ObjectKey{Namespace: w.RolloutNamespace, Name: w.RolloutName}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return hostmeter.ParseGrants(nil), nil
		}
		return nil, fmt.Errorf("rollout record: %w", err)
	}
	return hostmeter.ParseGrants(cm.Data), nil
}

// observed is, per composition id, the digests the host kubelet reported in the tenant's host
// namespace, in pods the vcluster syncer labelled as synced from a child and that carry the
// composition-id label. Pods without it, and pods of any other namespace, contribute nothing.
// Init and regular containers of every pod count.
func (w *TenantClaimsWriter) observed(ctx context.Context, hostNamespace string) (map[string]map[string]map[string]struct{}, error) {
	var pods corev1.PodList
	if err := w.Client.List(ctx, &pods, client.InNamespace(hostNamespace), client.HasLabels{hostmeter.ManagedByLabel, CompositionIDLabel, CompositionKindLabel}); err != nil {
		return nil, err
	}
	out := map[string]map[string]map[string]struct{}{}
	for _, p := range pods.Items {
		group := p.Labels[CompositionGroupLabel]
		id, kind := p.Labels[CompositionIDLabel], p.Labels[CompositionKindLabel]
		if p.Namespace != hostNamespace || id == "" || kind == "" {
			continue
		}
		for _, cs := range append(append([]corev1.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...) {
			if d, ok := blueprintindex.ParseImageID(cs.ImageID); ok {
				k := obsKey(id, kind, "")
				if out[k] == nil {
					out[k] = map[string]map[string]struct{}{}
				}
				if out[k][group] == nil {
					out[k][group] = map[string]struct{}{}
				}
				out[k][group][d] = struct{}{}
			}
		}
	}
	return out, nil
}

// tenants lists the tenant namespaces (label krateo.io/tenant, tenant id from krateo.io/tenant-user,
// which tenants cannot change). It needs only namespaces get/list: the claims use the host
// namespace and the tenant id, never the child's Services.
func (w *TenantClaimsWriter) tenants(ctx context.Context) ([]discovery.Child, error) {
	var nss corev1.NamespaceList
	if err := w.Client.List(ctx, &nss, client.MatchingLabels{discovery.TenantLabel: "true"}); err != nil {
		return nil, fmt.Errorf("list tenant namespaces: %w", err)
	}
	var out []discovery.Child
	for _, ns := range nss.Items {
		if ns.DeletionTimestamp != nil || ns.Labels[discovery.TenantUserLabel] == "" {
			continue
		}
		out = append(out, discovery.Child{Tenant: ns.Labels[discovery.TenantUserLabel], HostNamespace: ns.Name})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].HostNamespace < out[j].HostNamespace })
	return out, nil
}

// Reconcile runs one pass over every child. A child whose projection cannot be read keeps its earlier claims
// and does not stop the others.
func (w *TenantClaimsWriter) Reconcile(ctx context.Context) error {
	kinds, err := w.kindsOf(ctx)
	if err != nil {
		return err
	}
	ix, err := w.index(ctx)
	if err != nil {
		return err
	}
	gr, err := w.grants(ctx)
	if err != nil {
		return err
	}
	children, err := w.tenants(ctx)
	if err != nil {
		return err
	}
	wanted := map[string]struct{}{}
	for k := range kinds {
		wanted[k] = struct{}{}
	}
	var errs []error
	for _, ch := range children {
		if err := w.reconcileChild(ctx, ch, kinds, wanted, ix, gr); err != nil {
			errs = append(errs, fmt.Errorf("child %s: %w", ch.HostNamespace, err))
		}
	}
	return errors.Join(errs...)
}

func (w *TenantClaimsWriter) now() time.Time {
	if w.Now != nil {
		return w.Now()
	}
	return time.Now()
}

func (w *TenantClaimsWriter) reconcileChild(ctx context.Context, ch discovery.Child, kinds map[string]string, wanted map[string]struct{}, ix *blueprintindex.Index, gr *hostmeter.Grants) error {
	if len(wanted) == 0 {
		return nil
	}
	comps, err := w.Images.Compositions(ctx, ch, wanted)
	if err != nil {
		w.Metrics.refused.WithLabelValues("projection_unreadable").Inc()
		return err
	}
	seen, err := w.observed(ctx, ch.HostNamespace)
	if err != nil {
		return fmt.Errorf("host pods: %w", err)
	}
	claims := blueprintindex.NewTenantClaims(ch.Tenant)
	for _, c := range comps {
		bp, ok := kinds[c.Kind]
		switch {
		case !ok:
			w.Metrics.refused.WithLabelValues("claim_unknown_kind").Inc()
			continue
		case !c.HasField:
			continue // no information, not an empty set
		case c.Stale:
			w.Metrics.refused.WithLabelValues("claim_stale").Inc()
			continue
		case !gr.Granted(bp, ch.Tenant):
			w.Metrics.refused.WithLabelValues("claim_not_granted").Inc()
			continue
		}
		for _, imgID := range c.ImageIDs {
			d, ok := blueprintindex.ParseImageID(imgID)
			switch {
			case !ok:
				w.Metrics.refused.WithLabelValues("claim_no_digest").Inc()
			case len(ix.Lookup(d)) > 0:
				w.Metrics.refused.WithLabelValues("tenant_claim_shadowed").Inc()
			case !ranFor(seen, c, d):
				w.Metrics.refused.WithLabelValues("claim_not_observed").Inc()
			default:
				claims.Merge(bp, []string{d})
			}
		}
	}
	w.Metrics.lastProjectionRead.WithLabelValues(ch.Tenant).Set(float64(w.now().Unix()))
	return w.apply(ctx, claims)
}

// ranFor reports whether a pod of the claim's id and Kind ran the digest, and, when the claim names
// a group, a pod whose composition-group label equals it.
func ranFor(seen map[string]map[string]map[string]struct{}, c projectedimages.Composition, d string) bool {
	byGroup := seen[obsKey(c.ID, c.Kind, "")]
	if c.Group != "" {
		return has(byGroup[c.Group], d)
	}
	for _, set := range byGroup {
		if has(set, d) {
			return true
		}
	}
	return false
}

func has(m map[string]struct{}, k string) bool { _, ok := m[k]; return ok }

// apply appends the claims to the tenant's ConfigMap with the resourceVersion it read, and
// verifies the append-only invariant before writing.
func (w *TenantClaimsWriter) apply(ctx context.Context, add *blueprintindex.TenantClaims) error {
	total := 0
	for _, set := range add.ByBlueprint {
		total += len(set)
	}
	if total == 0 {
		return nil
	}
	name := blueprintindex.TenantClaimsName(add.Tenant)
	cm := &corev1.ConfigMap{}
	exists := true
	if err := w.Client.Get(ctx, client.ObjectKey{Namespace: w.ns(), Name: name}, cm); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		exists = false
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.ns()}}
	}
	cur, err := blueprintindex.DecodeTenantClaims(cm)
	if err != nil {
		return err
	}
	cur.Tenant = add.Tenant
	next := blueprintindex.NewTenantClaims(add.Tenant)
	for bp, set := range cur.ByBlueprint {
		next.Merge(bp, sortedDigests(set))
	}
	added := 0
	for bp, set := range add.ByBlueprint {
		added += next.Merge(bp, sortedDigests(set))
	}
	if !next.Contains(cur) {
		return errors.New("append-only invariant violated; refusing to write")
	}
	if added == 0 && exists {
		return nil
	}
	if next.Size() > MaxEntryBytes {
		w.Metrics.refused.WithLabelValues("entry_over_size_cap").Inc()
		return fmt.Errorf("tenant claims would be %d bytes, over the %d cap; refused", next.Size(), MaxEntryBytes)
	}
	next.Encode(cm)
	if exists {
		err = w.Client.Update(ctx, cm)
	} else {
		err = w.Client.Create(ctx, cm)
	}
	if err != nil {
		return err
	}
	w.Metrics.admitted.WithLabelValues("tenant_claim").Add(float64(added))
	w.Log.Info("tenant claims appended", "tenant", add.Tenant, "added", added)
	return nil
}

func sortedDigests(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
