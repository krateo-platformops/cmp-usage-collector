package childreader

import (
	"reflect"
	"testing"
)

func testResolver(cfg Config) *resolver {
	cfg = cfg.Defaults()
	return &resolver{
		comps:      map[string]compInfo{"web-1": {blueprint: "web-app", version: "v1", known: true}},
		kinds:      map[string]KindEntry{},
		platformNS: nsSet(cfg.PlatformNamespaces), platformBP: cfg.PlatformBlueprint,
		parentID: "parent-uid", parentVer: "v0", parentExists: true,
	}
}

func TestBucketPlatformNamespaces(t *testing.T) {
	rs := testResolver(Config{})
	web := map[string]string{CompositionIDLabel: "web-1"}
	for _, tc := range []struct {
		name, ns string
		labels   map[string]string
		id, bp   string
	}{
		{"krateo-system pod", "krateo-system", nil, "parent-uid", "selfservice-krateo"},
		{"kyverno pod", "kyverno", nil, "parent-uid", "selfservice-krateo"},
		{"kube-system pod", "kube-system", nil, "parent-uid", "selfservice-krateo"},
		{"tenant namespace, no composition id", "apps", nil, "", BlueprintUnattributed},
		{"labelled pod keeps its composition", "apps", web, "web-1", "web-app"},
	} {
		b, skip := rs.bucket(tc.ns, tc.labels)
		if skip || b.CompositionID != tc.id || b.Blueprint != tc.bp {
			t.Errorf("%s: got %+v skip=%v, want id=%q blueprint=%q", tc.name, b, skip, tc.id, tc.bp)
		}
	}
}

func TestPlatformSet(t *testing.T) {
	for _, tc := range []struct {
		name   string
		list   []string
		single string
		want   []string
	}{
		{"defaults", nil, "", DefaultPlatformNamespaces},
		{"list only", []string{"a", "b"}, "", []string{"a", "b"}},
		{"single is added to the list", []string{"a"}, "legacy", []string{"a", "legacy"}},
		{"single only is a list of one", nil, "legacy", []string{"legacy"}},
		{"duplicates and blanks dropped", []string{"a", " ", "a", ""}, "a", []string{"a"}},
	} {
		if got := PlatformSet(tc.list, tc.single); !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}
