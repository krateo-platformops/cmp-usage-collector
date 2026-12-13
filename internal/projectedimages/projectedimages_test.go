package projectedimages

import (
	"context"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	disc "github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

func obj(ns, name, version string, status map[string]any) *unstructured.Unstructured {
	u := &unstructured.Unstructured{Object: map[string]any{"status": status}}
	u.SetGroupVersionKind(schema.GroupVersionKind{Group: DefaultGroup, Version: version, Kind: DefaultKind})
	u.SetNamespace(ns)
	u.SetName(name)
	u.SetUID("x")
	u.SetCreationTimestamp(metav1.Now())
	return u
}

func entry(id, kind string, imgs ...any) map[string]any {
	m := map[string]any{"compositionId": id, "group": "composition.krateo.io", "kind": kind, "namespace": "apps"}
	if imgs != nil {
		m["images"] = imgs
	}
	return m
}

func reader(objs ...runtime.Object) *Reader {
	s := runtime.NewScheme()
	gv := schema.GroupVersion{Group: DefaultGroup, Version: "v1"}
	s.AddKnownTypeWithName(gv.WithKind(DefaultKind), &unstructured.Unstructured{})
	s.AddKnownTypeWithName(gv.WithKind(DefaultKind+"List"), &unstructured.UnstructuredList{})
	return &Reader{Parent: fake.NewClientBuilder().WithScheme(s).WithRuntimeObjects(objs...).Build(), Versions: []string{"v1"}}
}

var want = map[string]struct{}{"WebApp": {}}

func TestReadsOnlyTheChildsOwnHostNamespace(t *testing.T) {
	r := reader(
		obj("t-alice", "alice", "v1", map[string]any{DefaultField: []any{entry("c1", "WebApp", "a@sha256:1", "b@sha256:2"), entry("c2", "Db", "x"), entry("", "WebApp", "y")}}),
		obj("t-bob", "bob", "v1", map[string]any{DefaultField: []any{entry("c9", "WebApp", "bobs@sha256:9")}}),
	)
	got, err := r.Compositions(context.Background(), disc.Child{Tenant: "alice", HostNamespace: "t-alice"}, want)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].ID != "c1" || len(got[0].ImageIDs) != 2 || !got[0].HasField || got[0].Stale || got[1].Kind != "Db" {
		t.Fatalf("got %+v: only alice's own namespace, entries with an id, every Kind", got)
	}
}

func TestAbsentImagesIsNoInformationAndUnrefreshedIsStale(t *testing.T) {
	r := reader(obj("t-alice", "alice", "v1", map[string]any{
		DefaultField:        []any{entry("c1", "WebApp"), entry("c2", "WebApp", "a@sha256:1")},
		"unrefreshedFields": []any{"runningImagesByComposition"},
	}))
	got, err := r.Compositions(context.Background(), disc.Child{HostNamespace: "t-alice"}, want)
	if err != nil || len(got) != 2 {
		t.Fatalf("%v %+v", err, got)
	}
	if got[0].HasField || !got[0].Stale || !got[1].HasField || !got[1].Stale {
		t.Fatalf("%+v", got)
	}
}

func TestNoVersionsAndNoDiscoveryIsAnError(t *testing.T) {
	r := reader()
	r.Versions = nil
	if _, err := r.Compositions(context.Background(), disc.Child{HostNamespace: "t-alice"}, want); err == nil {
		t.Fatal("expected an error")
	}
}

func TestUnrefreshed(t *testing.T) {
	for _, c := range []struct {
		in   []string
		want bool
	}{
		{[]string{"f"}, true}, {[]string{"status.f"}, true}, {[]string{".f[0].images"}, true}, {[]string{"f.x"}, true},
		{[]string{"fOther"}, false}, {[]string{"conditions"}, false}, {nil, false},
	} {
		if got := Unrefreshed(c.in, "f"); got != c.want {
			t.Errorf("Unrefreshed(%v) = %v", c.in, got)
		}
	}
}
