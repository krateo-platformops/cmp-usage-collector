package tags_test

import (
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/tags"
)

func TestSplitOnTheFirstEqualsSign(t *testing.T) {
	got, d := tags.Split([]string{"env=prod", "expr=a=b", "bare", "owner=z", "owner=a", "ratio=1:2"})
	want := map[string]string{"env": "prod", "expr": "a=b", "bare": "", "owner": "a", "ratio": "1:2"}
	if !reflect.DeepEqual(got, want) || d[tags.ReasonDuplicate] != 1 {
		t.Fatalf("got %v dropped %v", got, d)
	}
}

func TestCleanLeavesOutWholeAndCounts(t *testing.T) {
	long := strings.Repeat("x", 64)
	in := map[string]string{
		"env": "prod", "k" + strings.Repeat("e", 62): strings.Repeat("v", 63), "empty": "",
		"composition_id": "x", "class": "x", "cmp.krateo.io/child": "x", "krateo.io/request-defaults": "x",
		"with.dot": "x", "-lead": "x", "a/b": "x", ".x": "x", "sp ace": "x", long: "x", "": "x",
		"toolong": long, "ctrl": "a\nb", "notutf8": string([]byte{0xff}),
	}
	got, d := tags.Clean(in)
	if len(got) != 4 || got["env"] != "prod" {
		t.Fatalf("kept %v", got)
	}
	if want := (tags.Dropped{tags.ReasonReserved: 4, tags.ReasonKey: 6, tags.ReasonValue: 3}); !reflect.DeepEqual(d, want) {
		t.Fatalf("dropped %v, want %v", d, want)
	}
	for r := range tags.Reserved {
		if out, _ := tags.Clean(map[string]string{r: "v"}); len(out) != 0 {
			t.Errorf("reserved key %q passed", r)
		}
	}
}

func TestMergeFirstLayerWinsAndIsBounded(t *testing.T) {
	many := map[string]string{}
	for i := 0; i < 60; i++ {
		many[fmt.Sprintf("k%02d", i)] = "v"
	}
	got, d := tags.Merge(map[string]string{"env": "resource"}, map[string]string{"env": "project"}, many)
	if got["env"] != "resource" || len(got) != tags.MaxPerRecord || d[tags.ReasonTooMany] != 11 || got["k48"] != "v" || got["k49"] != "" {
		t.Fatalf("%d tags, env=%q, dropped %v", len(got), got["env"], d)
	}
}

func TestUnreservedChangesNothingElse(t *testing.T) {
	in := map[string]string{"cost.center": "42", "a/b": "c", "sp ace": "x", "": "x", "long": strings.Repeat("v", 200), "cmp.krateo.io/other": "x",
		"composition_id": "x", "cmp.krateo.io/child": "x"}
	got, d := tags.Unreserved(in, "cmp.krateo.io/child")
	delete(in, "composition_id")
	delete(in, "cmp.krateo.io/child")
	if !reflect.DeepEqual(got, in) || !reflect.DeepEqual(d, tags.Dropped{tags.ReasonReserved: 2}) {
		t.Fatalf("got %v dropped %v", got, d)
	}
}

func TestKeyListKeepsItsOrder(t *testing.T) {
	got := tags.KeyList("team, cost-center\nowner\tteam bad/key basis ,, a")
	if !reflect.DeepEqual(got, []string{"team", "cost-center", "owner", "a"}) {
		t.Errorf("%v", got)
	}
}

func TestFromLabels(t *testing.T) {
	labels := map[string]string{"team": "red", "owner": "ada", "env": "", "long": strings.Repeat("x", 64), "basis": "free", "other": "x"}
	got, left := tags.FromLabels(labels, []string{"absent", "owner", "env", "long", "basis", "team"}, 1)
	if !reflect.DeepEqual(got, map[string]string{"owner": "ada"}) {
		t.Errorf("the first of the list, and only it: %v", got)
	}
	if want := (tags.Dropped{tags.ReasonValue: 2, tags.ReasonReserved: 1, tags.ReasonTooMany: 1}); !reflect.DeepEqual(left, want) {
		t.Errorf("left out %v, want %v", left, want)
	}
}
