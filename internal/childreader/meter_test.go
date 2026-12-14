package childreader

import (
	"strings"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
)

func def(spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "showback.krateo.io/v1alpha1", "kind": "MeterDefinition",
		"metadata": map[string]any{"name": "d"}, "spec": spec}}
}

func baseSpec() map[string]any {
	return map[string]any{
		"metric": "git.repository", "unit": "repository",
		"match":    map[string]any{"resource": map[string]any{"group": "git.example", "kind": "Repo"}},
		"quantity": map[string]any{"value": int64(1)},
	}
}

func TestParseMeterDefinitionRefusesWhatIsInvalid(t *testing.T) {
	for name, mut := range map[string]func(map[string]any){
		"bad metric":       func(s map[string]any) { s["metric"] = "Bad Metric" },
		"no unit":          func(s map[string]any) { delete(s, "unit") },
		"no kind":          func(s map[string]any) { s["match"] = map[string]any{"resource": map[string]any{"group": "g"}} },
		"no quantity":      func(s map[string]any) { delete(s, "quantity") },
		"value and path":   func(s map[string]any) { s["quantity"] = map[string]any{"value": int64(1), "path": "a.b"} },
		"class no default": func(s map[string]any) { s["class"] = map[string]any{"from": []any{}} },
		"bad mutate":       func(s map[string]any) { s["quantity"] = map[string]any{"path": "a", "mutate": "round"} },
	} {
		s := baseSpec()
		mut(s)
		if _, err := ParseMeterDefinition(def(s)); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if _, err := ParseMeterDefinition(def(baseSpec())); err != nil {
		t.Fatalf("valid refused: %v", err)
	}
}

func parse(t *testing.T, mut func(map[string]any)) MeterDefinition {
	t.Helper()
	s := baseSpec()
	mut(s)
	d, err := ParseMeterDefinition(def(s))
	if err != nil {
		t.Fatal(err)
	}
	return d
}

func TestClassFallbacksMapAndDefault(t *testing.T) {
	d := parse(t, func(s map[string]any) {
		s["class"] = map[string]any{
			"from": []any{
				map[string]any{"path": "spec.tier", "map": map[string]any{"gold": "premium", "silver": "standard"}},
				map[string]any{"path": "spec.size"},
			},
			"default": "basic",
		}
	})
	for _, c := range []struct {
		obj  map[string]any
		want string
	}{
		{map[string]any{"spec": map[string]any{"tier": "gold"}}, "premium"},
		{map[string]any{"spec": map[string]any{"tier": "bronze", "size": "large"}}, "large"}, // unmapped falls through
		{map[string]any{"spec": map[string]any{"size": "small"}}, "small"},
		{map[string]any{"spec": map[string]any{}}, "basic"},
		{map[string]any{}, "basic"},
	} {
		if got := d.Class(c.obj); got != c.want {
			t.Errorf("%v: class %q want %q", c.obj, got, c.want)
		}
	}
	if got := parse(t, func(map[string]any) {}).Class(map[string]any{"a": "b"}); got != "" {
		t.Errorf("a definition without class must give class \"\", got %q", got)
	}
}

func TestQuantityExtraction(t *testing.T) {
	obj := map[string]any{"spec": map[string]any{"gib": "10Gi", "n": int64(3), "f": 2.25, "on": true, "s": "7", "cpu": "250m", "x": "oops"}}
	for _, c := range []struct {
		name string
		q    map[string]any
		want float64
		err  bool
	}{
		{"constant", map[string]any{"value": 5.0}, 5, false},
		{"int", map[string]any{"path": "spec.n"}, 3, false},
		{"float ceil", map[string]any{"path": "spec.f", "mutate": "ceil"}, 3, false},
		{"float floor", map[string]any{"path": "spec.f", "mutate": "floor"}, 2, false},
		{"factor offset", map[string]any{"path": "spec.n", "factor": 2.0, "offset": 1.0}, 7, false},
		{"quantity string", map[string]any{"path": "spec.gib", "factor": 1.0 / (1 << 30)}, 10, false},
		{"milli", map[string]any{"path": "spec.cpu"}, 0.25, false},
		{"numeric string", map[string]any{"path": "spec.s"}, 7, false},
		{"numbool true", map[string]any{"path": "spec.on", "mutate": "numbool"}, 1, false},
		{"numbool number", map[string]any{"path": "spec.n", "mutate": "numbool"}, 1, false},
		{"missing", map[string]any{"path": "spec.nope"}, 0, true},
		{"not a number", map[string]any{"path": "spec.x"}, 0, true},
		{"negative", map[string]any{"path": "spec.n", "offset": -10.0}, 0, true},
	} {
		d := parse(t, func(s map[string]any) { s["quantity"] = c.q })
		got, err := d.Extract(obj)
		if (err != nil) != c.err || (err == nil && !near(got, c.want)) {
			t.Errorf("%s: got %v err %v, want %v err=%v", c.name, got, err, c.want, c.err)
		}
	}
}

func TestMatchesWhereAndBlueprints(t *testing.T) {
	d := parse(t, func(s map[string]any) {
		s["match"] = map[string]any{
			"resource":   map[string]any{"group": "git.example", "kind": "Repo"},
			"blueprints": []any{"web-app"},
			"where":      []any{map[string]any{"path": "spec.visibility", "equals": "private"}, map[string]any{"path": "spec.n", "equals": "3"}},
		}
	})
	obj := map[string]any{"spec": map[string]any{"visibility": "private", "n": int64(3)}}
	if !d.Matches(obj, "web-app") {
		t.Error("should match")
	}
	if d.Matches(obj, "other") || d.Matches(obj, "") {
		t.Error("blueprint filter ignored")
	}
	if d.Matches(map[string]any{"spec": map[string]any{"visibility": "public", "n": int64(3)}}, "web-app") {
		t.Error("where ignored")
	}
	if d.Matches(map[string]any{}, "web-app") {
		t.Error("a missing path must not match")
	}
}

func TestAttrsCarryDeclaredPathsAndNeverOverrideTheReserved(t *testing.T) {
	d := parse(t, func(s map[string]any) {
		s["attributes"] = map[string]any{"owner": map[string]any{"path": "spec.owner"}, "name": map[string]any{"path": "spec.owner"}, "absent": map[string]any{"path": "spec.zz"}}
	})
	u := &unstructured.Unstructured{Object: map[string]any{"kind": "Repo", "metadata": map[string]any{"name": "r", "namespace": "ns"}, "spec": map[string]any{"owner": "alice"}}}
	a := d.Attrs(u, "gold")
	if a["owner"] != "alice" || a["name"] != "r" || a["namespace"] != "ns" || a["kind"] != "Repo" || a["class"] != "gold" {
		t.Errorf("%v", a)
	}
	if _, ok := a["absent"]; ok {
		t.Errorf("an absent path must carry no attribute: %v", a)
	}
	if strings.Contains(a["name"], "alice") {
		t.Error("a declared attribute overrode a reserved one")
	}
}
