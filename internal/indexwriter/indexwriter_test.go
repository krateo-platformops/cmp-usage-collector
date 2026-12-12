package indexwriter

import (
	"context"
	"strings"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

const (
	approved = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	other    = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	i1       = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	i2       = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	i3       = "sha256:3333333333333333333333333333333333333333333333333333333333333333"
)

type fakeCharts map[string][]ChartImages

func (f fakeCharts) ChartImages(context.Context) (map[string][]ChartImages, error) { return f, nil }

func mkRecord(name string, data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: blueprintindex.RecordPrefix + name, Namespace: blueprintindex.Namespace}, Data: data}
}

func sandbox(run, bp string, imageIDs ...string) []client.Object {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "bp-sbx-" + run,
		Labels: map[string]string{SandboxRunLabel: run}, Annotations: map[string]string{SandboxBlueprintAnnot: bp}}}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: ns.Name}}
	for i, id := range imageIDs {
		p.Status.ContainerStatuses = append(p.Status.ContainerStatuses, corev1.ContainerStatus{Name: string(rune('a' + i)), ImageID: "reg/app@" + id})
	}
	return []client.Object{ns, p}
}

func newWriter(src ChartImagesSource, objs ...client.Object) (*Writer, client.Client) {
	c := fake.NewClientBuilder().WithObjects(objs...).Build()
	return &Writer{Client: c, Charts: src, Log: logr.Discard(), Metrics: NewMetrics(nil)}, c
}

func entry(t *testing.T, c client.Client, bp string) *blueprintindex.Blueprint {
	t.Helper()
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + bp}, cm); err != nil {
		t.Fatal(err)
	}
	b, err := blueprintindex.Decode(cm)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestAdmitsOnlyApprovedDigest(t *testing.T) {
	w, c := newWriter(fakeCharts{"bp": {
		{ChartDigest: approved, RenderedWith: "defaults", Images: []ImageRef{{Ref: "reg/app:1", Digest: i1}, {Ref: "reg/tagonly:1"}, {Ref: "reg/pinned@" + i2}}},
		{ChartDigest: other, RenderedWith: "defaults", Images: []ImageRef{{Ref: "reg/x", Digest: i3}}}, // a chart that is not the approved one
	}}, mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved}))
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	b := entry(t, c, "bp")
	if len(b.Charts) != 1 || len(b.Charts[approved]) != 2 {
		t.Fatalf("%v", b.Charts)
	}
	if _, ok := b.Charts[approved][i3]; ok {
		t.Fatal("an image of an unapproved chart was indexed")
	}
	if _, ok := b.Charts[other]; ok {
		t.Fatal("unapproved chart digest got an entry")
	}
	if b.Mode != blueprintindex.ModeHost {
		t.Fatalf("mode %q", b.Mode)
	}
}

func TestNoRecordNoEntry(t *testing.T) {
	w, c := newWriter(fakeCharts{"ghost": {{ChartDigest: approved, RenderedWith: "defaults", Images: []ImageRef{{Digest: i1}}}}})
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	var l corev1.ConfigMapList
	_ = c.List(context.Background(), &l, client.InNamespace(blueprintindex.Namespace))
	if len(l.Items) != 0 {
		t.Fatal("entry written without a record")
	}
}

func TestSandboxObservationsAndAppendOnly(t *testing.T) {
	objs := append(sandbox("run1", "bp", i1, i2), mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved, blueprintindex.KeyApprovedMetering: "adapter"}))
	w, c := newWriter(nil, objs...)
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	b := entry(t, c, "bp")
	if len(b.Charts[approved]) != 2 || b.Mode != blueprintindex.ModeAdapter {
		t.Fatalf("%v %q", b.Charts, b.Mode)
	}
	// The sandbox namespace is deleted; the index keeps what it learned.
	var ns corev1.Namespace
	_ = c.Get(context.Background(), client.ObjectKey{Name: "bp-sbx-run1"}, &ns)
	_ = c.Delete(context.Background(), &ns)
	// A new run observes a different image (an image appears) and the record's approved digest
	// moves to a new chart version.
	for _, o := range sandbox("run2", "bp", i3) {
		_ = c.Create(context.Background(), o)
	}
	rec := mkRecord("bp", nil)
	_ = c.Get(context.Background(), client.ObjectKeyFromObject(rec), rec)
	rec.Data[blueprintindex.KeyApproved] = other
	_ = c.Update(context.Background(), rec)
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	b = entry(t, c, "bp")
	if len(b.Charts[approved]) != 2 {
		t.Fatalf("older approved version lost images: %v", b.Charts)
	}
	if len(b.Charts[other]) != 1 {
		t.Fatalf("%v", b.Charts)
	}
	// Idempotent: a further pass changes nothing (resourceVersion stays).
	cm := &corev1.ConfigMap{}
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + "bp"}, cm)
	rv := cm.ResourceVersion
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	_ = c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + "bp"}, cm)
	if cm.ResourceVersion != rv {
		t.Fatal("no-op pass wrote")
	}
}

func TestSandboxTestedDigestMismatchRefused(t *testing.T) {
	rollout := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "blueprint-rollout", Namespace: "krateo-system"}, Data: map[string]string{"bp.tested-digest": other}}
	objs := append(sandbox("run1", "bp", i1), mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved}), rollout)
	w, c := newWriter(nil, objs...)
	w.RolloutNamespace, w.RolloutName = "krateo-system", "blueprint-rollout"
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + "bp"}, cm); err == nil {
		t.Fatal("images of a sandbox that tested another digest were indexed")
	}
}

func TestSandboxWithoutAnnotationOrOutsidePrefixIgnored(t *testing.T) {
	objs := []client.Object{mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved})}
	objs = append(objs, sandbox("run1", "", i1)...)
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-x", Labels: map[string]string{SandboxRunLabel: "r"}, Annotations: map[string]string{SandboxBlueprintAnnot: "bp"}}}
	objs = append(objs, ns, &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "p", Namespace: "tenant-x"},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "c", ImageID: "r@" + i2}}}})
	w, c := newWriter(nil, objs...)
	if err := w.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}
	var l corev1.ConfigMapList
	_ = c.List(context.Background(), &l, client.InNamespace(blueprintindex.Namespace), client.MatchingLabels{blueprintindex.LabelIndex: "true"})
	if len(l.Items) != 0 {
		t.Fatalf("indexed from a namespace that is not a sandbox run: %d", len(l.Items))
	}
}

func TestSizeCapRefused(t *testing.T) {
	var imgs []ImageRef
	for i := 0; i < 15000; i++ {
		d := "sha256:" + strings.Repeat("0", 56) + strings.Repeat("a", 0) + pad(i)
		imgs = append(imgs, ImageRef{Digest: d})
	}
	w, c := newWriter(fakeCharts{"bp": {{ChartDigest: approved, RenderedWith: "defaults", Images: imgs}}},
		mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved}))
	if err := w.Reconcile(context.Background()); err == nil {
		t.Fatal("over-cap entry written")
	}
	cm := &corev1.ConfigMap{}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + "bp"}, cm); err == nil {
		t.Fatal("ConfigMap created")
	}
}

func pad(i int) string {
	const hex = "0123456789abcdef"
	b := []byte("00000000")
	for j := 7; j >= 0; j-- {
		b[j] = hex[i&0xf]
		i >>= 4
	}
	return string(b)
}

func TestSandboxAdmittedWhenTestedDigestMatchesOrIsAbsent(t *testing.T) {
	for name, data := range map[string]map[string]string{"equal": {"bp.tested-digest": approved}, "absent": {"other.tested-digest": approved}} {
		rollout := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "blueprint-rollout", Namespace: "krateo-system"}, Data: data}
		objs := append(sandbox("run1", "bp", i1), mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved}), rollout)
		w, c := newWriter(nil, objs...)
		w.RolloutNamespace, w.RolloutName = "krateo-system", "blueprint-rollout"
		if err := w.Reconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if b := entry(t, c, "bp"); len(b.Charts[approved]) != 1 {
			t.Fatalf("%s: %v", name, b.Charts)
		}
	}
}

func TestMeteringComesFromTheApprovedRecordKey(t *testing.T) {
	for _, tc := range []struct{ val, want string }{{"", blueprintindex.ModeHost}, {"host", blueprintindex.ModeHost}, {"adapter", blueprintindex.ModeAdapter}} {
		data := map[string]string{blueprintindex.KeyApproved: approved, "chart.metering": "adapter"} // a pending submission's key is ignored
		if tc.val != "" {
			data[blueprintindex.KeyApprovedMetering] = tc.val
		}
		w, c := newWriter(nil, append(sandbox("r", "bp", i1), mkRecord("bp", data))...)
		if err := w.Reconcile(context.Background()); err != nil {
			t.Fatal(err)
		}
		if got := entry(t, c, "bp").Mode; got != tc.want {
			t.Fatalf("approved.metering=%q: index metering %q, want %q", tc.val, got, tc.want)
		}
	}
	// a value outside adapter|host is never written
	w, c := newWriter(nil, append(sandbox("r", "bp", i1), mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved, blueprintindex.KeyApprovedMetering: "bogus"}))...)
	_ = w.Reconcile(context.Background())
	var l corev1.ConfigMapList
	_ = c.List(context.Background(), &l, client.InNamespace(blueprintindex.Namespace), client.MatchingLabels{blueprintindex.LabelIndex: "true"})
	if len(l.Items) != 0 {
		t.Fatal("an index was written for an invalid approved.metering")
	}
}

// TestRenderedWithAcceptedSet drives a CompositionDefinition through the real source and the
// writer, and asserts what the index holds.
func TestRenderedWithAcceptedSet(t *testing.T) {
	for _, tc := range []struct {
		renderedWith string
		indexed      bool
	}{
		{"defaults", true},
		{"defaults+render-values", true},
		{"", false},
		{"values", false},
		{"defaults+other", false},
		{"Defaults", false},
	} {
		t.Run("renderedWith="+tc.renderedWith, func(t *testing.T) {
			cd := &unstructured.Unstructured{Object: map[string]any{
				"apiVersion": "core.krateo.io/v1alpha1", "kind": "CompositionDefinition",
				"metadata": map[string]any{"name": "bp", "namespace": "default"},
				"status": map[string]any{"chartImages": map[string]any{
					"chartDigest": approved, "renderedWith": tc.renderedWith,
					"images": []any{map[string]any{"ref": "reg/app@" + i1, "digest": i1}},
				}},
			}}
			cdc := fake.NewClientBuilder().WithObjects(cd).Build()
			w, c := newWriter(&CompositionDefinitions{Reader: cdc}, mkRecord("bp", map[string]string{blueprintindex.KeyApproved: approved}))
			if err := w.Reconcile(context.Background()); err != nil {
				t.Fatal(err)
			}
			cm := &corev1.ConfigMap{}
			err := c.Get(context.Background(), client.ObjectKey{Namespace: blueprintindex.Namespace, Name: blueprintindex.CMPrefix + "bp"}, cm)
			if !tc.indexed {
				// nothing admitted: either no entry was written, or it holds no image
				if err == nil {
					b, derr := blueprintindex.Decode(cm)
					if derr != nil {
						t.Fatal(derr)
					}
					if len(b.Charts[approved]) != 0 {
						t.Fatalf("renderedWith %q must not be indexed, got %v", tc.renderedWith, b.Charts)
					}
				} else if !apierrors.IsNotFound(err) {
					t.Fatal(err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			b, derr := blueprintindex.Decode(cm)
			if derr != nil {
				t.Fatal(derr)
			}
			if _, ok := b.Charts[approved][i1]; !ok || len(b.Charts[approved]) != 1 {
				t.Fatalf("renderedWith %q: want exactly %s indexed, got %v", tc.renderedWith, i1, b.Charts)
			}
		})
	}
}
