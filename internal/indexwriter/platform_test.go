package indexwriter

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

func platformCD(name, chartDigest, renderedWith string, images ...map[string]any) *unstructured.Unstructured {
	imgs := make([]any, 0, len(images))
	for _, i := range images {
		imgs = append(imgs, i)
	}
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "core.krateo.io/v1alpha1", "kind": "CompositionDefinition",
		"metadata": map[string]any{"name": name, "namespace": "krateo-system"},
		"status": map[string]any{"chartImages": map[string]any{
			"chartDigest": chartDigest, "renderedWith": renderedWith, "images": imgs,
		}},
	}}
}

func img(ref, digest string) map[string]any {
	m := map[string]any{"ref": ref}
	if digest != "" {
		m["digest"] = digest
	}
	return m
}

// platformWriter has the platform source on, reading krateo-system/installer from the same
// (uncached) client the writer uses.
func platformWriter(objs ...client.Object) (*Writer, client.Client) {
	w, c := newWriter(nil, objs...)
	w.Platform = &PlatformCD{Reader: c, Namespace: "krateo-system", Name: "installer"}
	w.PlatformBlueprint = "platform"
	return w, c
}

func hasEntry(t *testing.T, c client.Client, bp string) bool {
	t.Helper()
	err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + bp}, &corev1.ConfigMap{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err == nil
}

func TestPlatformEntryWithoutARecord(t *testing.T) {
	w, c := platformWriter(platformCD("installer", approved, "defaults+render-values",
		img("reg/a@"+i1, i1), img("reg/b:1", i2), img("reg/tagonly:1", "")))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: "blueprint-images-platform"}, cm); err != nil {
		t.Fatal(err)
	}
	if cm.Data["metering"] != "host" {
		t.Fatalf("metering %q", cm.Data["metering"])
	}
	// The key is the CD's chart digest, the value sorted digests of the digest-bearing images only.
	if got := cm.Data[blueprintindex.ChartKey(approved)]; got != i1+","+i2 {
		t.Fatalf("value %q", got)
	}
	if cm.Labels[blueprintindex.LabelBlueprint] != "platform" || cm.Labels[blueprintindex.LabelIndex] != "true" {
		t.Fatalf("labels %v", cm.Labels)
	}
}

func TestPlatformRequiresRenderValues(t *testing.T) {
	for _, rw := range []string{"defaults", "", "values", "defaults+other"} {
		w, c := platformWriter(platformCD("installer", approved, rw, img("reg/a@"+i1, i1)))
		if err := w.Reconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if hasEntry(t, c, "platform") {
			t.Fatalf("renderedWith %q was indexed", rw)
		}
	}
}

func TestPlatformDigestFromRefOnly(t *testing.T) {
	w, c := platformWriter(platformCD("installer", approved, "defaults+render-values", img("reg/a@"+i1, ""), img("reg/b:1", "")))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := entry(t, c, "platform").Charts[approved]; len(got) != 1 {
		t.Fatalf("%v", got)
	}
}

func TestPlatformTagOnlyDefaultsSkippedCleanly(t *testing.T) {
	// What the installer reports today: defaults, one tag-only image. No write, no error.
	w, c := platformWriter(platformCD("installer", approved, "defaults", img("reg/a:1", "")))
	for i := 0; i < 2; i++ {
		if err := w.Reconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("entry written")
	}
}

func TestPlatformChartDigestMustBeADigest(t *testing.T) {
	w, c := platformWriter(platformCD("installer", "sha256:xyz", "defaults+render-values", img("reg/a@"+i1, i1)))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("malformed chart digest indexed")
	}
}

func TestPlatformReadsOnlyTheConfiguredDefinition(t *testing.T) {
	// A CD of another name, and one with the platform name as its blueprint label, are not the source.
	other := platformCD("other", approved, "defaults+render-values", img("reg/a@"+i1, i1))
	labelled := platformCD("x", approved, "defaults+render-values", img("reg/a@"+i2, i2))
	labelled.SetNamespace("krateo-system")
	labelled.SetLabels(map[string]string{"krateo.io/blueprint": "platform"})
	w, c := platformWriter(other, labelled)
	w.Charts = &CompositionDefinitions{Reader: c}
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("platform entry written without the configured definition")
	}
}

func TestPlatformNameSkipsRecordAndSandboxSources(t *testing.T) {
	objs := append(sandbox("r1", "platform", i3),
		mkRecord("platform", map[string]string{blueprintindex.KeyApproved: approved}))
	w, c := platformWriter(objs...)
	w.Charts = fakeCharts{"platform": {{ChartDigest: approved, RenderedWith: "defaults", Images: []ImageRef{{Digest: i2}}}}}
	// No installer CD: the platform source has nothing, and nothing else may fill the entry.
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("record, CD or sandbox fed the reserved platform entry")
	}
	// With the source on, the entry holds the installer's images only.
	if err := c.Create(context.Background(), platformCD("installer", other2, "defaults+render-values", img("reg/a@"+i1, i1))); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	b := entry(t, c, "platform")
	if len(b.Charts) != 1 || len(b.Charts[other2]) != 1 {
		t.Fatalf("%v", b.Charts)
	}
	if _, ok := b.Charts[other2][i1]; !ok {
		t.Fatalf("%v", b.Charts)
	}
}

const other2 = "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"

func TestPlatformSourceOffKeepsRecordPath(t *testing.T) {
	w, c := newWriter(fakeCharts{"platform": {{ChartDigest: approved, RenderedWith: "defaults", Images: []ImageRef{{Digest: i1}}}}},
		mkRecord("platform", map[string]string{blueprintindex.KeyApproved: approved}))
	w.PlatformBlueprint = "platform"
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !hasEntry(t, c, "platform") {
		t.Fatal("with the platform source off the writer must behave as before")
	}
}

func TestPlatformAppendOnlyAndOnlyNewDigests(t *testing.T) {
	cd := platformCD("installer", approved, "defaults+render-values", img("reg/a@"+i1, i1), img("reg/b@"+i2, i2))
	w, c := platformWriter(cd)
	ctx := context.Background()
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	get := func() *corev1.ConfigMap {
		cm := &corev1.ConfigMap{}
		if err := c.Get(ctx, client.ObjectKey{Namespace: blueprintindex.Namespace, Name: "blueprint-images-platform"}, cm); err != nil {
			t.Fatal(err)
		}
		return cm
	}
	rv := get().ResourceVersion
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if get().ResourceVersion != rv {
		t.Fatal("an unchanged pass wrote")
	}
	// A roll: a new chart digest with one old and one new image. The old key is untouched and the
	// new key holds only the digest the entry did not hold.
	cur := &unstructured.Unstructured{}
	cur.SetGroupVersionKind(compositionDefinition)
	if err := c.Get(ctx, client.ObjectKey{Namespace: "krateo-system", Name: "installer"}, cur); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(cur.Object, other2, "status", "chartImages", "chartDigest")
	_ = unstructured.SetNestedSlice(cur.Object, []any{img("reg/a@"+i1, i1), img("reg/c@"+i3, i3)}, "status", "chartImages", "images")
	if err := c.Update(ctx, cur); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	cm := get()
	if cm.Data[blueprintindex.ChartKey(approved)] != i1+","+i2 {
		t.Fatalf("old key changed: %q", cm.Data[blueprintindex.ChartKey(approved)])
	}
	if cm.Data[blueprintindex.ChartKey(other2)] != i3 {
		t.Fatalf("new key: %q", cm.Data[blueprintindex.ChartKey(other2)])
	}
	// The next roll keeps only known digests: the key must still exist (empty value).
	if err := c.Get(ctx, client.ObjectKey{Namespace: "krateo-system", Name: "installer"}, cur); err != nil {
		t.Fatal(err)
	}
	_ = unstructured.SetNestedField(cur.Object, "sha256:"+strings.Repeat("d", 64), "status", "chartImages", "chartDigest")
	if err := c.Update(ctx, cur); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if v, ok := get().Data["sha256-"+strings.Repeat("d", 64)]; !ok || v != "" {
		t.Fatalf("empty key not written: %v %q", ok, v)
	}
}

func TestPlatformSizeCapRefused(t *testing.T) {
	var imgs []map[string]any
	for i := 0; i < 15000; i++ {
		imgs = append(imgs, img("", "sha256:"+strings.Repeat("0", 56)+pad(i)))
	}
	w, c := platformWriter(platformCD("installer", approved, "defaults+render-values", imgs...))
	if err := w.Reconcile(context.Background()); err == nil {
		t.Fatal("over-cap platform entry written")
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("ConfigMap created over the cap")
	}
}

func TestPlatformMissingDefinitionIsNotAnError(t *testing.T) {
	w, c := platformWriter()
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("entry without a source")
	}
}
