package blueprintindex

import (
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	h1 = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	h2 = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	h3 = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	c1 = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	c2 = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func TestParseImageID(t *testing.T) {
	for in, want := range map[string]string{
		"docker.io/library/busybox@" + h1:            h1,
		"docker-pullable://nginx@" + h1:              h1,
		"sha256:" + strings.Repeat("1", 64):          h1,
		"docker://sha256:" + strings.Repeat("1", 64): h1,
		"":                  "",
		"busybox:latest":    "",
		"repo@sha256:short": "",
	} {
		got, ok := ParseImageID(in)
		if got != want || ok != (want != "") {
			t.Errorf("%q -> %q,%v want %q", in, got, ok, want)
		}
	}
}

func TestChartKeyRoundTrip(t *testing.T) {
	k := ChartKey(c1)
	if strings.Contains(k, ":") {
		t.Fatalf("%q is not a valid ConfigMap key", k)
	}
	d, ok := ChartDigestOfKey(k)
	if !ok || d != c1 {
		t.Fatal(d, ok)
	}
	if _, ok := ChartDigestOfKey("metering"); ok || k != "sha256-"+strings.Repeat("a", 64) {
		t.Fatal("metering is not a chart key")
	}
}

func TestAppendOnlyMergeAndEncode(t *testing.T) {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: CMPrefix + "bp", Namespace: Namespace}}
	b := NewBlueprint("bp")
	b.Mode = ModeHost
	b.Merge(c1, []string{h2, h1})
	b.Encode(cm)
	if cm.Data[ChartKey(c1)] != h1+","+h2 {
		t.Fatalf("not sorted: %q", cm.Data[ChartKey(c1)])
	}
	if cm.Labels[LabelIndex] != "true" || cm.Labels[LabelBlueprint] != "bp" {
		t.Fatal(cm.Labels)
	}

	// Next pass: decode, add a digest and a second chart version; nothing is removed.
	cur, err := Decode(cm)
	if err != nil {
		t.Fatal(err)
	}
	next := NewBlueprint("bp")
	for cd, set := range cur.Charts {
		for d := range set {
			next.Merge(cd, []string{d})
		}
	}
	if n := next.Merge(c1, []string{h1, h3}); n != 1 {
		t.Fatalf("added %d, want only the new digest", n)
	}
	next.Merge(c2, []string{h3})
	if !next.Contains(cur) {
		t.Fatal("merge dropped something")
	}
	if cur.Contains(next) {
		t.Fatal("Contains must be one-directional")
	}
	next.Encode(cm)
	back, _ := Decode(cm)
	if len(back.Charts) != 2 || len(back.Charts[c1]) != 3 {
		t.Fatalf("%v", back.Charts)
	}
	// Re-merging the same content is a no-op.
	if n := back.Merge(c1, []string{h1, h2, h3}); n != 0 {
		t.Fatal("idempotence")
	}
}

func TestDecodeRefusesMalformedImages(t *testing.T) {
	cm := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: CMPrefix + "bp"}, Data: map[string]string{ChartKey(c1): "latest"}}
	if _, err := Decode(cm); err == nil {
		t.Fatal("a tag in an images value must be refused")
	}
}

func TestIndexLookupModeAndVersion(t *testing.T) {
	mk := func(name, mode, rv string, ds ...string) corev1.ConfigMap {
		b := NewBlueprint(name)
		b.Mode = mode
		b.Merge(c1, ds)
		cm := corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: CMPrefix + name, ResourceVersion: rv}}
		b.Encode(&cm)
		return cm
	}
	ix, bad := Build([]corev1.ConfigMap{mk("a", ModeHost, "1", h1), mk("b", ModeAdapter, "1", h2, h1)})
	if len(bad) != 0 {
		t.Fatal(bad)
	}
	if got := ix.Lookup(h1); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("%v", got)
	}
	if got := ix.Lookup(h3); len(got) != 0 {
		t.Fatal(got)
	}
	if ix.Mode("b") != ModeAdapter || ix.Mode("a") != ModeHost || ix.Mode("nope") != ModeHost {
		t.Fatal("mode")
	}
	ix2, _ := Build([]corev1.ConfigMap{mk("a", ModeHost, "2", h1), mk("b", ModeAdapter, "1", h2, h1)})
	if ix.Version == ix2.Version || len(ix.Version) != 12 {
		t.Fatal("version must change with a resourceVersion")
	}
}
