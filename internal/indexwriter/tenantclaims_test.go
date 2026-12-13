package indexwriter

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/projectedimages"
)

var (
	dApp  = "sha256:" + strings.Repeat("a", 63) + "1" // a digest the tenant chose
	dPlat = "sha256:" + strings.Repeat("b", 63) + "1" // in the platform entry
	dDB   = "sha256:" + strings.Repeat("c", 63) + "1" // in another blueprint's entry
	dMade = "sha256:" + strings.Repeat("d", 63) + "1" // never ran on the host
)

type fakeImages struct {
	byTenant map[string][]projectedimages.Composition
	err      error
	asked    map[string]struct{}
}

func (f *fakeImages) Compositions(_ context.Context, ch discovery.Child, kinds map[string]struct{}) ([]projectedimages.Composition, error) {
	f.asked = kinds
	if f.err != nil {
		return nil, f.err
	}
	return f.byTenant[ch.Tenant], nil
}

func imageID(d string) string { return "registry.example/app@" + d }

// tenantObjs is a tenant namespace with a child (vcluster "vc") and the pods the host ran in it.
func tenantObjs(tenant string, ran ...string) []client.Object {
	ns := "t-" + tenant
	objs := []client.Object{
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns, Labels: map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: tenant}}},
		&corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: "x-x-vc", Namespace: ns,
			Labels:      map[string]string{discovery.ManagedByLabel: "vc"},
			Annotations: map[string]string{discovery.ObjectNameAnnot: "svc", discovery.ObjectNamespaceAnnot: "default"}}},
	}
	for i, d := range ran {
		objs = append(objs, &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "p" + string(rune('a'+i)), Namespace: ns, Labels: map[string]string{discovery.ManagedByLabel: "vc", CompositionIDLabel: "c1", CompositionKindLabel: "WebApp"}},
			Status:     corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "c", ImageID: imageID(d)}}},
		})
	}
	return objs
}

func idx(bp, mode string, digests ...string) *corev1.ConfigMap {
	b := blueprintindex.NewBlueprint(bp)
	b.Mode = mode
	b.Merge(approved, digests)
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: blueprintindex.CMPrefix + bp, Namespace: blueprintindex.Namespace}}
	b.Encode(cm)
	return cm
}

func rollout(data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "blueprint-rollout", Namespace: "krateo-system"}, Data: data}
}

type env struct {
	w   *TenantClaimsWriter
	c   client.Client
	img *fakeImages
	reg *prometheus.Registry
}

func newEnv(img *fakeImages, objs ...client.Object) *env {
	c := fake.NewClientBuilder().WithObjects(objs...).Build()
	reg := prometheus.NewRegistry()
	return &env{c: c, img: img, reg: reg, w: &TenantClaimsWriter{
		Client: c, Images: img, PlatformBlueprint: "platform", RolloutNamespace: "krateo-system", RolloutName: "blueprint-rollout",
		Log: logr.Discard(), Metrics: NewMetrics(reg),
	}}
}

func (e *env) refused(reason string) float64 {
	return testutil.ToFloat64(e.w.Metrics.refused.WithLabelValues(reason))
}

// claims reads a tenant's stored claims (nil when the ConfigMap does not exist).
func (e *env) claims(t *testing.T, tenant string) *blueprintindex.TenantClaims {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := e.c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.TenantClaimsName(tenant)}, cm); err != nil {
		return nil
	}
	tc, err := blueprintindex.DecodeTenantClaims(cm)
	if err != nil {
		t.Fatal(err)
	}
	return tc
}

func (e *env) holds(t *testing.T, tenant, bp, digest string) bool {
	tc := e.claims(t, tenant)
	if tc == nil {
		return false
	}
	_, ok := tc.ByBlueprint[bp][digest]
	return ok
}

func comp(kind, uid string, ids ...string) projectedimages.Composition {
	c := projectedimages.Composition{Kind: kind, ID: uid, HasField: true}
	for _, d := range ids {
		c.ImageIDs = append(c.ImageIDs, imageID(d))
	}
	return c
}

// base is the parent: two approved host blueprints (web-app, db), a platform entry, web-app and
// db granted to alice, and a pod of alice's that ran the digests below.
func baseObjs(ran ...string) []client.Object {
	return baseWith(map[string]string{"web-app.stage": "selected", "web-app.tenants": "alice", "db.stage": "selected", "db.tenants": "bob"}, ran...)
}

func baseWith(grants map[string]string, ran ...string) []client.Object {
	return append(tenantObjs("alice", ran...),
		mkRecord("web-app", map[string]string{"approved.digest": approved, "chart.url": "oci://ghcr.io/krateo-blueprints/charts/web-app"}),
		mkRecord("db", map[string]string{"approved.digest": approved, "chart.url": "oci://ghcr.io/krateo-blueprints/charts/db"}),
		idx("platform", "host", dPlat),
		idx("db", "host", dDB),
		rollout(grants),
	)
}

func TestKindOfMirrorsTheRolloutRule(t *testing.T) {
	for _, c := range []struct {
		url, want string
		ok        bool
	}{
		{"oci://ghcr.io/x/charts/web-app", "WebApp", true},
		{"oci://ghcr.io/x/charts/db", "Db", true},
		{"oci://ghcr.io/x/a-b-c", "ABC", true},          // each hyphen part title-cased
		{"oci://ghcr.io/x/web_app", "WebApp", true},     // underscore read as hyphen
		{"oci://ghcr.io/x/web-app2x", "WebApp2x", true}, // only the first letter is upper-cased
		{"oci://ghcr.io/x/a.b", "A.B", true},            // title: a word starts after a separator
		{"oci://ghcr.io/x/web--app", "WebApp", true},    // empty part adds nothing
		{"https://ghcr.io/x/web-app", "", false},        // not oci://
		{"oci://web-app", "", false},                    // no repo/chart
		{"oci://ghcr.io/x/web app", "", false},          // space
		{"", "", false},
	} {
		got, ok := KindOf(c.url)
		if got != c.want || ok != c.ok {
			t.Errorf("KindOf(%q) = %q,%v want %q,%v", c.url, got, ok, c.want, c.ok)
		}
	}
}

// The Kind comes from the chart name in chart.url, not from the blueprint name.
func TestKindFollowsTheChartNotTheBlueprintName(t *testing.T) {
	objs := append(baseObjs(dApp), mkRecord("shop", map[string]string{"approved.digest": approved, "chart.url": "oci://ghcr.io/x/charts/web-app"}))
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{}}
	e := newEnv(img, objs...)
	_ = e.w.Reconcile(context.Background())
	// WebApp is claimed by two blueprints (web-app, shop): ambiguous, so not asked for at all.
	if _, ok := img.asked["WebApp"]; ok {
		t.Fatalf("an ambiguous Kind was used: %v", img.asked)
	}
	if _, ok := img.asked["Db"]; !ok {
		t.Fatalf("asked %v", img.asked)
	}
}

func TestRecordWithoutAcceptableChartURLOrReservedNameHasNoKind(t *testing.T) {
	objs := append(baseObjs(), mkRecord("nourl", map[string]string{"approved.digest": approved}),
		mkRecord("openstack", map[string]string{"approved.digest": approved, "chart.url": "oci://ghcr.io/x/openstack"}))
	img := &fakeImages{}
	e := newEnv(img, objs...)
	_ = e.w.Reconcile(context.Background())
	for _, k := range []string{"Nourl", "Openstack"} {
		if _, ok := img.asked[k]; ok {
			t.Fatalf("%s asked: %v", k, img.asked)
		}
	}
}

func TestClaimStoredWhenHostRanItAndTenantHoldsTheGrant(t *testing.T) {
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("WebApp", "c1", dApp)}}}
	e := newEnv(img, baseObjs(dApp)...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !e.holds(t, "alice", "web-app", dApp) {
		t.Fatal("claim not stored")
	}
	// Only the Kinds of approved host blueprints are asked of the child.
	if _, ok := img.asked["WebApp"]; !ok {
		t.Fatalf("asked %v", img.asked)
	}
	if _, ok := img.asked["Platform"]; ok {
		t.Fatal("the platform name is never a claim target")
	}
}

func TestHostileClaimsAreInert(t *testing.T) {
	cases := []struct {
		name   string
		comps  []projectedimages.Composition
		ran    []string
		reason string
	}{
		{"digest the host never saw", []projectedimages.Composition{comp("WebApp", "c1", dMade)}, []string{dApp}, "claim_not_observed"},
		{"blueprint not granted to the tenant", []projectedimages.Composition{comp("Db", "c1", dApp)}, []string{dApp}, "claim_not_granted"},
		{"digest shared with the platform entry", []projectedimages.Composition{comp("WebApp", "c1", dPlat)}, []string{dPlat}, "tenant_claim_shadowed"},
		{"digest of another blueprint", []projectedimages.Composition{comp("WebApp", "c1", dDB)}, []string{dDB}, "tenant_claim_shadowed"},
		{"forged Kind", []projectedimages.Composition{comp("Platform", "c1", dApp)}, []string{dApp}, "claim_unknown_kind"},
		{"Kind of no blueprint", []projectedimages.Composition{comp("Whatever", "c1", dApp)}, []string{dApp}, "claim_unknown_kind"},
	}
	for _, c := range cases {
		img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": c.comps}}
		e := newEnv(img, baseObjs(c.ran...)...)
		if err := e.w.Reconcile(context.Background()); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if tc := e.claims(t, "alice"); tc != nil {
			t.Errorf("%s: stored %+v", c.name, tc.ByBlueprint)
		}
		if e.refused(c.reason) != 1 {
			t.Errorf("%s: refused{%s} = %v, want 1", c.name, c.reason, e.refused(c.reason))
		}
		// The global entries are untouched.
		for bp, want := range map[string]string{"platform": dPlat, "db": dDB} {
			var cm corev1.ConfigMap
			_ = e.c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + bp}, &cm)
			if cm.Data[blueprintindex.ChartKey(approved)] != want {
				t.Errorf("%s: global entry %s changed: %v", c.name, bp, cm.Data)
			}
		}
	}
}

// Forging the Kind in the projection alone no longer works: the host pod's Kind label must match.
// A tenant that forges the Kind in BOTH the pod label and the projection, for a blueprint it IS
// granted, lands on that blueprint (the residual the design accepts: same compute rate, only the
// blueprint fee differs).
func TestForgedKindNeedsThePodLabelToo(t *testing.T) {
	grants := map[string]string{"web-app.stage": "selected", "web-app.tenants": "alice", "db.stage": "all"}
	forged := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("Db", "c1", dApp)}}}

	e := newEnv(forged, append(baseWith(grants), syncedPodKind("p", "t-alice", "c1", "WebApp", dApp))...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.claims(t, "alice") != nil || e.refused("claim_not_observed") != 1 {
		t.Fatalf("a projection-only forgery produced a claim: %+v", e.claims(t, "alice"))
	}

	e = newEnv(forged, append(baseWith(grants), syncedPodKind("p", "t-alice", "c1", "Db", dApp))...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !e.holds(t, "alice", "db", dApp) || e.holds(t, "alice", "web-app", dApp) {
		t.Fatalf("claims: %+v", e.claims(t, "alice"))
	}
}

func TestStaleFieldsAddNothingAndAbsentFieldKeepsEarlierClaim(t *testing.T) {
	stale := comp("WebApp", "c1", dApp)
	stale.Stale = true
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {stale}}}
	e := newEnv(img, baseObjs(dApp)...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.claims(t, "alice") != nil || e.refused("claim_stale") != 1 {
		t.Fatal("a stale field produced a claim")
	}
	// Refreshed: claim lands. Then the field disappears and the child errors: the claim stays.
	img.byTenant["alice"] = []projectedimages.Composition{comp("WebApp", "c1", dApp)}
	_ = e.w.Reconcile(context.Background())
	if !e.holds(t, "alice", "web-app", dApp) {
		t.Fatal("claim not stored once refreshed")
	}
	img.byTenant["alice"] = []projectedimages.Composition{{Kind: "WebApp", ID: "c1"}}
	_ = e.w.Reconcile(context.Background())
	img.err = errors.New("child down")
	if err := e.w.Reconcile(context.Background()); err == nil {
		t.Fatal("an unreadable child must be reported")
	}
	img.err = nil
	img.byTenant["alice"] = nil
	_ = e.w.Reconcile(context.Background())
	if !e.holds(t, "alice", "web-app", dApp) {
		t.Fatal("an earlier claim was removed (the table is append-only)")
	}
}

func TestClaimsAreTenantScoped(t *testing.T) {
	objs := append(baseWith(map[string]string{"web-app.stage": "selected", "web-app.tenants": "alice"}, dApp), tenantObjs("bob", dApp)...)
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{
		"alice": {comp("WebApp", "c1", dApp)},
		"bob":   {comp("WebApp", "c1", dApp)}, // bob is not granted
	}}
	e := newEnv(img, objs...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !e.holds(t, "alice", "web-app", dApp) || e.claims(t, "bob") != nil {
		t.Fatal("claims leaked across tenants or bypassed a grant")
	}
}

func TestReconcileIsDeterministicAndIdempotent(t *testing.T) {
	run := func() map[string]string {
		img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {
			comp("WebApp", "c1", dApp), comp("WebApp", "c1", dApp),
		}}}
		e := newEnv(img, baseObjs(dApp)...)
		for i := 0; i < 3; i++ {
			if err := e.w.Reconcile(context.Background()); err != nil {
				t.Fatal(err)
			}
		}
		var cm corev1.ConfigMap
		if err := e.c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.TenantClaimsName("alice")}, &cm); err != nil {
			t.Fatal(err)
		}
		if cm.ResourceVersion != "1" {
			t.Fatalf("an unchanged pass rewrote the ConfigMap (resourceVersion %s)", cm.ResourceVersion)
		}
		return cm.Data
	}
	a, b := run(), run()
	if len(a) != 1 || a["web-app"] != dApp || b["web-app"] != a["web-app"] {
		t.Fatalf("data: %v vs %v", a, b)
	}
}

func TestTenantClaimsNameIsStableAndValid(t *testing.T) {
	if got := blueprintindex.TenantClaimsName("alice"); got != "blueprint-tenant-images-alice" {
		t.Fatal(got)
	}
	a := blueprintindex.TenantClaimsName("Alice_Smith")
	if a != blueprintindex.TenantClaimsName("Alice_Smith") || a == blueprintindex.TenantClaimsName("alice_smith") {
		t.Fatalf("hashed name unstable or colliding: %s", a)
	}
}

// syncedPod is a pod as the vcluster syncer leaves it on the host: the inner workload's labels
// kept (composition-id when it carries one), plus managed-by and the inner namespace.
func syncedPod(name, ns, compID string, containers ...string) *corev1.Pod {
	return syncedPodKind(name, ns, compID, "WebApp", containers...)
}

func syncedPodKind(name, ns, compID, kind string, containers ...string) *corev1.Pod {
	l := map[string]string{discovery.ManagedByLabel: "vc", "vcluster.loft.sh/namespace": "apps"}
	if compID != "" {
		l[CompositionIDLabel] = compID
	}
	if kind != "" {
		l[CompositionKindLabel] = kind
	}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns, Labels: l}}
	for i, d := range containers {
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: "c" + string(rune('0'+i)), ImageID: imageID(d)})
	}
	return p
}

// objsWithPods is the base parent with alice's namespace holding exactly the given pods.
func objsWithPods(pods ...*corev1.Pod) []client.Object {
	objs := baseWith(map[string]string{"web-app.stage": "selected", "web-app.tenants": "alice,bob"})
	for _, p := range pods {
		objs = append(objs, p)
	}
	return objs
}

func TestMultiContainerPodsClaimEveryDigestOfTheComposition(t *testing.T) {
	dSide := "sha256:" + strings.Repeat("e", 63) + "1"
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("WebApp", "c1", dApp, dSide)}}}
	e := newEnv(img, objsWithPods(syncedPod("p1", "t-alice", "c1", dApp, dSide))...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !e.holds(t, "alice", "web-app", dApp) || !e.holds(t, "alice", "web-app", dSide) {
		t.Fatalf("claims: %+v", e.claims(t, "alice"))
	}
}

func TestPodWithoutCompositionIDProvesNothing(t *testing.T) {
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("WebApp", "c1", dApp)}}}
	e := newEnv(img, objsWithPods(syncedPod("p1", "t-alice", "", dApp))...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.claims(t, "alice") != nil || e.refused("claim_not_observed") != 1 {
		t.Fatalf("a pod with no composition-id produced a claim: %+v", e.claims(t, "alice"))
	}
}

// A digest the host ran for ANOTHER composition of the same tenant does not back this one.
func TestDigestObservedForAnotherCompositionIsNotThisOnes(t *testing.T) {
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("WebApp", "c1", dApp)}}}
	e := newEnv(img, objsWithPods(syncedPod("p1", "t-alice", "c2", dApp))...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.claims(t, "alice") != nil || e.refused("claim_not_observed") != 1 {
		t.Fatal("a digest seen under another composition id backed the claim")
	}
}

// Planted control: the digest and the composition id both exist, but the pod runs in BOB's host
// namespace. Alice's claim must be refused, and bob's pod must not be attributed to alice.
func TestPlantedControlCrossTenantAttributionIsRefused(t *testing.T) {
	objs := append(objsWithPods(), tenantObjs("bob")...)
	objs = append(objs, syncedPod("bobs", "t-bob", "c1", dApp))
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("WebApp", "c1", dApp)}}}
	e := newEnv(img, objs...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.claims(t, "alice") != nil || e.refused("claim_not_observed") != 1 {
		t.Fatalf("alice claimed a digest only bob's namespace ran: %+v", e.claims(t, "alice"))
	}
	// The control proper: put the same pod in alice's namespace and the claim lands, so the
	// refusal above is about the namespace and nothing else.
	objs = append(objsWithPods(syncedPod("alices", "t-alice", "c1", dApp)), tenantObjs("bob")...)
	objs = append(objs, syncedPod("bobs", "t-bob", "c1", dApp))
	e = newEnv(&fakeImages{byTenant: img.byTenant}, objs...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !e.holds(t, "alice", "web-app", dApp) {
		t.Fatal("control failed: the claim did not land with the pod in the tenant's own namespace")
	}
	if e.claims(t, "bob") != nil {
		t.Fatal("a claim was attributed to bob from alice's projection")
	}
}

func TestProjectionUnreadableIsCountedAndKeepsEarlierClaims(t *testing.T) {
	img := &fakeImages{err: errors.New("boom")}
	e := newEnv(img, baseObjs(dApp)...)
	if err := e.w.Reconcile(context.Background()); err == nil {
		t.Fatal("an unreadable projection must be reported")
	}
	if e.refused("projection_unreadable") != 1 {
		t.Fatal("not counted")
	}
}

// The host proof needs the id AND the Kind to match: a pod of the same id but another Kind, or no
// Kind label, backs nothing; a projected entry with an empty Kind is never guessed.
func TestHostProofRequiresKindAndEmptyKindIsUnattributable(t *testing.T) {
	img := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("WebApp", "c1", dApp)}}}
	for name, pod := range map[string]*corev1.Pod{
		"other kind": syncedPodKind("p", "t-alice", "c1", "Db", dApp),
		"no kind":    syncedPodKind("p", "t-alice", "c1", "", dApp),
	} {
		e := newEnv(img, objsWithPods(pod)...)
		if err := e.w.Reconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if e.claims(t, "alice") != nil || e.refused("claim_not_observed") != 1 {
			t.Fatalf("%s: backed a claim", name)
		}
	}
	empty := &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {comp("", "c1", dApp)}}}
	e := newEnv(empty, objsWithPods(syncedPod("p", "t-alice", "c1", dApp))...)
	if err := e.w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.claims(t, "alice") != nil || e.refused("claim_unknown_kind") != 1 {
		t.Fatal("an empty Kind was attributed")
	}
}

// A claim that names a group needs a host pod labelled with that group; a claim with no group is
// not judged on it.
func TestHostProofJudgesGroupWhenTheClaimHasOne(t *testing.T) {
	withGroup := func(g string) *corev1.Pod {
		p := syncedPod("p", "t-alice", "c1", dApp)
		if g != "" {
			p.Labels[CompositionGroupLabel] = g
		}
		return p
	}
	claim := func(group string) *fakeImages {
		c := comp("WebApp", "c1", dApp)
		c.Group = group
		return &fakeImages{byTenant: map[string][]projectedimages.Composition{"alice": {c}}}
	}
	for name, tc := range map[string]struct {
		claimGroup, podGroup string
		lands                bool
	}{
		"mismatch":            {"composition.krateo.io", "other.io", false},
		"pod has no group":    {"composition.krateo.io", "", false},
		"match":               {"composition.krateo.io", "composition.krateo.io", true},
		"claim has no group":  {"", "other.io", true},
		"neither has a group": {"", "", true},
	} {
		e := newEnv(claim(tc.claimGroup), objsWithPods(withGroup(tc.podGroup))...)
		if err := e.w.Reconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := e.holds(t, "alice", "web-app", dApp); got != tc.lands {
			t.Errorf("%s: claim landed = %v, want %v", name, got, tc.lands)
		}
		if !tc.lands && e.refused("claim_not_observed") != 1 {
			t.Errorf("%s: not refused as claim_not_observed", name)
		}
	}
}
