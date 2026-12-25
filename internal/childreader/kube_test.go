package childreader

import (
	"context"
	"errors"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"
)

func fakeDisc(cs *kubefake.Clientset, lists ...*metav1.APIResourceList) {
	cs.Resources = lists
}

func skObj(version, name, ns, uid string, access map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "composition.krateo.io/" + version, "kind": "SelfserviceKrateo",
		"metadata": map[string]any{"name": name, "namespace": ns, "uid": uid},
	}}
	if access != nil {
		u.Object["status"] = map[string]any{"childAccess": access}
	}
	return u
}

func TestKubeParentDiscoversServedVersionsAndMergesByUID(t *testing.T) {
	cs := kubefake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-alice", Labels: map[string]string{TenantUserLabel: "alice"}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-bob", Labels: map[string]string{TenantUserLabel: "bob"}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "stray"}},
	)
	res := func(gv string) *metav1.APIResourceList {
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{
			{Name: "selfservicekrateos", Kind: "SelfserviceKrateo", Namespaced: true, Verbs: []string{"list"}},
			{Name: "selfservicekrateos/status", Kind: "SelfserviceKrateo", Namespaced: true},
		}}
	}
	fakeDisc(cs, res("composition.krateo.io/v0-3-0"), res("composition.krateo.io/v0-2-1"))
	access := map[string]any{"version": "v1", "secretRef": map[string]any{"name": "reader", "key": "kubeconfig"}, "identity": "showback-reader", "observedAt": "2026-12-14T09:00:00Z"}
	gvr := func(v string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: CompositionGroup, Version: v, Resource: "selfservicekrateos"}
	}
	scheme := runtime.NewScheme()
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(scheme, map[schema.GroupVersionResource]string{
		gvr("v0-3-0"): "SelfserviceKrateoList", gvr("v0-2-1"): "SelfserviceKrateoList", MeterDefinitionGVR: "MeterDefinitionList"},
		// the newer schema version prunes status.childAccess; the older one carries it
		skObj("v0-3-0", "sk-alice", "tenant-alice", "u-a", nil), skObj("v0-2-1", "sk-alice", "tenant-alice", "u-a", access),
		skObj("v0-3-0", "sk-bob", "tenant-bob", "u-b", map[string]any{"version": "v1", "secretRef": map[string]any{"name": "b", "key": "kubeconfig"}}),
		skObj("v0-3-0", "sk-stray", "stray", "u-s", access),
	)
	p := &KubeParent{CS: cs, Dyn: dyn, Disc: cs.Discovery()}
	kids, unlabelled, err := p.Children(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]Child{}
	for _, c := range kids {
		by[c.UID] = c
	}
	if len(by) != 2 {
		t.Fatalf("a composition in a namespace without a tenant label has no tenant: %+v", kids)
	}
	if len(unlabelled) != 1 || unlabelled[0] != "u-s" {
		t.Errorf("a composition without a tenant label is reported as unlabelled: %v", unlabelled)
	}
	if a := by["u-a"]; a.Tenant != "alice" || a.Access == nil || a.Access.SecretRef.Name != "reader" || a.Access.SecretRef.Key != "kubeconfig" || a.Access.Identity != "showback-reader" || a.Access.ObservedAt.IsZero() {
		t.Errorf("the version that carries childAccess must win: %+v", a)
	}
	if b := by["u-b"]; b.Tenant != "bob" || b.Access == nil || b.Access.SecretRef.Name != "b" {
		t.Errorf("%+v", b)
	}
	// An unknown childAccess version is no usable access.
	if c, _ := parseChild(skObj("v1", "x", "tenant-alice", "u", map[string]any{"version": "v2", "secretRef": map[string]any{"name": "n", "key": "k"}}), map[string]string{"tenant-alice": "alice"}); c.Access != nil {
		t.Error("an unsupported childAccess version was accepted")
	}
}

// Kind not served is an error, never an empty list: it may be a CRD roll, and an empty answer would retire every tenant.
func TestKubeParentKindNotServedIsAnError(t *testing.T) {
	cs := kubefake.NewSimpleClientset()
	p := &KubeParent{CS: cs, Dyn: dynfake.NewSimpleDynamicClient(runtime.NewScheme()), Disc: cs.Discovery()}
	kids, _, err := p.Children(context.Background())
	if !errors.Is(err, ErrCompositionKindNotServed) || kids != nil {
		t.Fatalf("%v %v", kids, err)
	}
}

// Served, listed in every version, zero items: a complete, empty answer.
func TestKubeParentServedWithZeroItemsIsEmptyWithoutError(t *testing.T) {
	cs := kubefake.NewSimpleClientset()
	fakeDisc(cs, &metav1.APIResourceList{GroupVersion: "composition.krateo.io/v0-3-0", APIResources: []metav1.APIResource{{Name: "selfservicekrateos", Kind: "SelfserviceKrateo", Namespaced: true, Verbs: []string{"list"}}}})
	g := schema.GroupVersionResource{Group: CompositionGroup, Version: "v0-3-0", Resource: "selfservicekrateos"}
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{g: "SelfserviceKrateoList"})
	p := &KubeParent{CS: cs, Dyn: dyn, Disc: cs.Discovery()}
	kids, _, err := p.Children(context.Background())
	if err != nil || len(kids) != 0 {
		t.Fatalf("%v %v", kids, err)
	}
}

func TestKubeParentMeterDefinitionsSkipsInvalidAndSurvivesNoCRD(t *testing.T) {
	good := def(baseSpec())
	good.SetName("good")
	bad := def(map[string]any{"metric": "BAD"})
	bad.SetName("bad")
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{MeterDefinitionGVR: "MeterDefinitionList"}, good, bad)
	p := &KubeParent{CS: kubefake.NewSimpleClientset(), Dyn: dyn}
	defs, invalid, err := p.MeterDefinitions(context.Background())
	if err != nil || len(defs) != 1 || defs[0].Name != "good" || invalid != 1 {
		t.Fatalf("%v %d %v", defs, invalid, err)
	}
	dyn2 := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{MeterDefinitionGVR: "MeterDefinitionList"})
	dyn2.PrependReactor("list", "meterdefinitions", func(clienttesting.Action) (bool, runtime.Object, error) {
		return true, nil, notFound()
	})
	defs, _, err = (&KubeParent{CS: kubefake.NewSimpleClientset(), Dyn: dyn2}).MeterDefinitions(context.Background())
	if err != nil || len(defs) != 0 {
		t.Fatalf("a cluster without the CRD has no definitions: %v %v", defs, err)
	}
}

func TestKubeParentKubeconfigReadsOneKeyByName(t *testing.T) {
	cs := kubefake.NewSimpleClientset(&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "r", Namespace: "tenant-alice"}, Data: map[string][]byte{"kubeconfig": []byte("kc"), "other": []byte("x")}})
	p := &KubeParent{CS: cs}
	b, err := p.Kubeconfig(context.Background(), "tenant-alice", SecretRef{Name: "r", Key: "kubeconfig"})
	if err != nil || string(b) != "kc" {
		t.Fatalf("%q %v", b, err)
	}
	for _, ref := range []SecretRef{{Name: "missing", Key: "kubeconfig"}, {Name: "r", Key: "nokey"}} {
		if _, err := p.Kubeconfig(context.Background(), "tenant-alice", ref); !isNoCred(err) {
			t.Errorf("%+v: %v", ref, err)
		}
	}
	// The collector holds `get` on named Secrets only: no list, no watch.
	for _, a := range cs.Actions() {
		if a.GetResource().Resource == "secrets" && a.GetVerb() != "get" {
			t.Errorf("secret verb %s", a.GetVerb())
		}
	}
}

func TestKubeChildReadsPodsCompositionsObjectsAndMetrics(t *testing.T) {
	cs := kubefake.NewSimpleClientset(&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "apps"}})
	cs.Resources = []*metav1.APIResourceList{
		{GroupVersion: "composition.krateo.io/v1", APIResources: []metav1.APIResource{{Name: "webapps", Kind: "WebApp", Namespaced: true, Verbs: []string{"list"}}}},
		{GroupVersion: "git.example/v1", APIResources: []metav1.APIResource{{Name: "repos", Kind: "Repo", Namespaced: true, Verbs: []string{"list"}}}},
		{GroupVersion: "metrics.k8s.io/v1beta1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "PodMetrics", Namespaced: true, Verbs: []string{"list"}}}},
	}
	g := func(gr, v, r string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: gr, Version: v, Resource: r}
	}
	pm := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "metrics.k8s.io/v1beta1", "kind": "PodMetrics",
		"metadata":   map[string]any{"name": "p", "namespace": "apps"},
		"containers": []any{map[string]any{"name": "main", "usage": map[string]any{"cpu": "250m", "memory": "512Mi"}}}}}
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		g(CompositionGroup, "v1", "webapps"): "WebAppList", g("git.example", "v1", "repos"): "RepoList", g("metrics.k8s.io", "v1beta1", "pods"): "PodMetricsList"},
	)
	for gv, o := range map[schema.GroupVersionResource]*unstructured.Unstructured{
		g("git.example", "v1", "repos"):        ptr(managed("git.example", "Repo", "r", "u-r", "", nil)),
		g("metrics.k8s.io", "v1beta1", "pods"): pm,
		g(CompositionGroup, "v1", "webapps"):   {Object: map[string]any{"apiVersion": "composition.krateo.io/v1", "kind": "WebApp", "metadata": map[string]any{"name": "w", "namespace": "apps", "uid": "u-w"}}},
	} {
		if _, err := dyn.Resource(gv).Namespace("apps").Create(context.Background(), o, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	k := NewKubeChild(cs, dyn, cs.Discovery())
	ctx := context.Background()
	if pods, err := k.Pods(ctx); err != nil || len(pods) != 1 {
		t.Fatalf("pods %v %v", pods, err)
	}
	if cs, err := k.Compositions(ctx); err != nil || len(cs) != 1 {
		t.Fatalf("compositions %v %v", cs, err)
	}
	if o, err := k.Objects(ctx, "git.example", "Repo"); err != nil || len(o) != 1 {
		t.Fatalf("objects %v %v", o, err)
	}
	if _, err := k.Objects(ctx, "git.example", "Nope"); err != ErrKindNotServed {
		t.Errorf("an uninstalled kind is zero objects, got %v", err)
	}
	if !k.MetricsServed(ctx) {
		t.Fatal("metrics are served")
	}
	u, err := k.PodMetrics(ctx)
	if err != nil || !near(u["apps/p"].CPU["main"], 0.25) || !near(u["apps/p"].MemGiB["main"], 0.5) {
		t.Fatalf("%+v %v", u, err)
	}
	cs2 := kubefake.NewSimpleClientset()
	if NewKubeChild(cs2, dynfake.NewSimpleDynamicClient(runtime.NewScheme()), cs2.Discovery()).MetricsServed(ctx) {
		t.Error("metrics reported served on a child that does not serve them")
	}
}

func ptr[T any](v T) *T { return &v }

// A version that cannot be listed (or discovered) makes the whole listing fail: a shorter list would read as deleted tenants.
func TestKubeParentPartialListingIsAFailure(t *testing.T) {
	cs := kubefake.NewSimpleClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-alice", Labels: map[string]string{TenantUserLabel: "alice"}}})
	res := func(gv string) *metav1.APIResourceList {
		return &metav1.APIResourceList{GroupVersion: gv, APIResources: []metav1.APIResource{{Name: "selfservicekrateos", Kind: "SelfserviceKrateo", Namespaced: true, Verbs: []string{"list"}}}}
	}
	fakeDisc(cs, res("composition.krateo.io/v0-3-0"), res("composition.krateo.io/v0-2-1"))
	gvr := func(v string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: CompositionGroup, Version: v, Resource: "selfservicekrateos"}
	}
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		gvr("v0-3-0"): "SelfserviceKrateoList", gvr("v0-2-1"): "SelfserviceKrateoList"},
		skObj("v0-3-0", "sk-alice", "tenant-alice", "u-a", nil))
	dyn.PrependReactor("list", "selfservicekrateos", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if a.GetResource().Version == "v0-2-1" {
			return true, nil, errors.New("etcd timeout")
		}
		return false, nil, nil
	})
	p := &KubeParent{CS: cs, Dyn: dyn, Disc: cs.Discovery()}
	if kids, _, err := p.Children(context.Background()); err == nil {
		t.Fatalf("one version failed to list and the listing still succeeded: %+v", kids)
	}
}
