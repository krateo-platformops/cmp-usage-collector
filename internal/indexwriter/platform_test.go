package indexwriter

import (
	"context"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// The fixtures use a neutral group, kind and names: the source assumes nothing about the object.
var widgetGVR = schema.GroupVersionResource{Group: "example.test", Version: "v9", Resource: "widgets"}

const (
	srcNS   = "ns-a"
	srcName = "w-1"
)

func widget(status map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "example.test/v9", "kind": "Widget",
		"metadata": map[string]any{"name": srcName, "namespace": srcNS},
		"status":   status,
	}}
}

func pimg(digests []any, pods, missing int64) map[string]any {
	return map[string]any{"platformImages": map[string]any{"digests": digests, "pods": pods, "missingImageID": missing}}
}

func dynClient(objs ...runtime.Object) *dynfake.FakeDynamicClient {
	return dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{widgetGVR: "WidgetList"}, objs...)
}

func source(dc *dynfake.FakeDynamicClient) *PlatformObject {
	return &PlatformObject{Client: dc, Group: "example.test", Version: "v9", Resource: "widgets", Namespace: srcNS, Name: srcName}
}

func platformWriter(dc *dynfake.FakeDynamicClient, objs ...client.Object) (*Writer, client.Client) {
	w, c := newWriter(nil, objs...)
	w.Platform = source(dc)
	w.PlatformBlueprint = "platform"
	return w, c
}

func platformCM(t *testing.T, c client.Client) *corev1.ConfigMap {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: "blueprint-images-platform"}, cm); err != nil {
		t.Fatal(err)
	}
	return cm
}

func hasEntry(t *testing.T, c client.Client, bp string) bool {
	t.Helper()
	err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + bp}, &corev1.ConfigMap{})
	if err != nil && !apierrors.IsNotFound(err) {
		t.Fatal(err)
	}
	return err == nil
}

func platformDigests(t *testing.T, c client.Client) map[string]struct{} {
	t.Helper()
	all := map[string]struct{}{}
	for _, set := range entry(t, c, "platform").Charts {
		for d := range set {
			all[d] = struct{}{}
		}
	}
	return all
}

func TestPlatformHappyPath(t *testing.T) {
	w, c := platformWriter(dynClient(widget(pimg([]any{i2, i1}, 7, 0))))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	cm := platformCM(t, c)
	if cm.Data["metering"] != "host" {
		t.Fatalf("metering %q", cm.Data["metering"])
	}
	if cm.Labels[blueprintindex.LabelBlueprint] != "platform" || cm.Labels[blueprintindex.LabelIndex] != "true" {
		t.Fatalf("labels %v", cm.Labels)
	}
	if got := platformDigests(t, c); len(got) != 2 {
		t.Fatalf("digests %v", got)
	}
	if n := testutil.ToFloat64(w.Metrics.platformReads.WithLabelValues("ok")); n != 1 {
		t.Fatalf("ok reads %v", n)
	}
	// An unchanged pass writes nothing.
	rv := cm.ResourceVersion
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if platformCM(t, c).ResourceVersion != rv {
		t.Fatal("an unchanged pass wrote")
	}
}

func TestPlatformInvalidDigestsDropped(t *testing.T) {
	bad := []any{
		"sha256:xyz", "sha256:" + strings.ToUpper(strings.Repeat("a", 64)), "md5:abc", "",
		"sha256:" + strings.Repeat("a", 63), "sha256:" + strings.Repeat("a", 65), int64(42), "x" + i3,
	}
	w, c := platformWriter(dynClient(widget(pimg(append([]any{i1}, bad...), 1, 0))))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	got := platformDigests(t, c)
	if _, ok := got[i1]; !ok || len(got) != 1 {
		t.Fatalf("digests %v", got)
	}
	if n := testutil.ToFloat64(w.Metrics.refused.WithLabelValues("platform_invalid_digest")); n != float64(len(bad)) {
		t.Fatalf("dropped count %v want %d", n, len(bad))
	}
}

func TestPlatformAbsentKeepsPreviousEntry(t *testing.T) {
	ctx := context.Background()
	dc := dynClient(widget(pimg([]any{i1, i2}, 2, 0)))
	w, c := platformWriter(dc)
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	before := platformCM(t, c)

	// The field disappears.
	if err := dc.Resource(widgetGVR).Namespace(srcNS).Delete(ctx, srcName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dc.Resource(widgetGVR).Namespace(srcNS).Create(ctx, widget(map[string]any{"other": "x"}), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(ctx); err != nil {
		t.Fatalf("an absent field is not an error: %v", err)
	}
	if n := testutil.ToFloat64(w.Metrics.platformReads.WithLabelValues("field_absent")); n != 1 {
		t.Fatalf("field_absent %v", n)
	}
	// The object disappears.
	if err := dc.Resource(widgetGVR).Namespace(srcNS).Delete(ctx, srcName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(ctx); err != nil {
		t.Fatalf("a missing object is not an error: %v", err)
	}
	if n := testutil.ToFloat64(w.Metrics.platformReads.WithLabelValues("object_missing")); n != 1 {
		t.Fatalf("object_missing %v", n)
	}
	// An empty list (a transient projection) does not wipe it either.
	if _, err := dc.Resource(widgetGVR).Namespace(srcNS).Create(ctx, widget(pimg([]any{}, 0, 0)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	after := platformCM(t, c)
	if after.ResourceVersion != before.ResourceVersion || len(platformDigests(t, c)) != 2 {
		t.Fatal("previous platform entry changed")
	}
}

func TestPlatformMissingImageIDMetric(t *testing.T) {
	w, c := platformWriter(dynClient(widget(pimg([]any{i1}, 5, 3))))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if v := testutil.ToFloat64(w.Metrics.platformMissing); v != 3 {
		t.Fatalf("missing gauge %v", v)
	}
	// The partial list is still indexed (append-only: more digests may follow).
	if !hasEntry(t, c, "platform") {
		t.Fatal("partial list not indexed")
	}
}

func TestPlatformAppendOnlyAcrossRolls(t *testing.T) {
	ctx := context.Background()
	dc := dynClient(widget(pimg([]any{i1, i2}, 2, 0)))
	w, c := platformWriter(dc)
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	// A roll replaces i2 by i3: i2 stays indexed, i3 is added.
	if err := dc.Resource(widgetGVR).Namespace(srcNS).Delete(ctx, srcName, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dc.Resource(widgetGVR).Namespace(srcNS).Create(ctx, widget(pimg([]any{i1, i3}, 2, 0)), metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := w.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	if got := platformDigests(t, c); len(got) != 3 {
		t.Fatalf("digests %v", got)
	}
}

func TestPlatformCustomStatusPath(t *testing.T) {
	obj := widget(map[string]any{"nested": map[string]any{"images": map[string]any{"digests": []any{i1}}}})
	w, c := platformWriter(dynClient(obj))
	w.Platform.(*PlatformObject).StatusPath = "status.nested.images"
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(platformDigests(t, c)) != 1 {
		t.Fatal("custom path not read")
	}
}

func TestPlatformReadsOnlyTheConfiguredObject(t *testing.T) {
	other := widget(pimg([]any{i1}, 1, 0))
	other.SetName("other")
	w, c := platformWriter(dynClient(other))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("entry written from an object that is not the configured one")
	}
}

func TestPlatformNameSkipsRecordAndSandboxSources(t *testing.T) {
	objs := append(sandbox("r1", "platform", i3),
		mkRecord("platform", map[string]string{blueprintindex.KeyApproved: approved}))
	w, c := platformWriter(dynClient(), objs...)
	w.Charts = fakeCharts{"platform": {{ChartDigest: approved, RenderedWith: "defaults", Images: []ImageRef{{Digest: i2}}}}}
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("record, CD or sandbox fed the reserved platform entry")
	}
}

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

func TestPlatformSizeCapRefused(t *testing.T) {
	var ds []any
	for i := 0; i < 15000; i++ {
		ds = append(ds, "sha256:"+strings.Repeat("0", 56)+pad(i))
	}
	w, c := platformWriter(dynClient(widget(pimg(ds, 1, 0))))
	if err := w.Reconcile(context.Background()); err == nil {
		t.Fatal("over-cap platform entry written")
	}
	if hasEntry(t, c, "platform") {
		t.Fatal("ConfigMap created over the cap")
	}
}

func TestPlatformObjectValidate(t *testing.T) {
	ok := PlatformObject{Version: "v9", Resource: "widgets", Namespace: "n", Name: "x"}
	if err := ok.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, mut := range []func(*PlatformObject){
		func(p *PlatformObject) { p.Version = "" }, func(p *PlatformObject) { p.Resource = "" },
		func(p *PlatformObject) { p.Namespace = "" }, func(p *PlatformObject) { p.Name = " " },
	} {
		p := ok
		mut(&p)
		if p.Validate() == nil {
			t.Fatalf("%+v accepted", p)
		}
	}
}
