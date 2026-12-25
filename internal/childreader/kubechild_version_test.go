package childreader

import (
	"context"
	"errors"
	"testing"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// versionEnv is a child that serves one composition kind in a set of versions that the test changes between snapshots.
type versionEnv struct {
	cs      *kubefake.Clientset
	k       *KubeChild
	served  map[string]bool // versions the listing still answers for
	listErr error           // when set, every listing fails with it
}

func newVersionEnv(t *testing.T, versions ...string) *versionEnv {
	t.Helper()
	e := &versionEnv{cs: kubefake.NewSimpleClientset(), served: map[string]bool{}}
	kinds := map[schema.GroupVersionResource]string{}
	for _, v := range []string{"v1-0-0", "v1-0-1"} {
		kinds[schema.GroupVersionResource{Group: CompositionGroup, Version: v, Resource: "webapps"}] = "WebAppList"
	}
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), kinds)
	for v := range kinds {
		o := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "composition.krateo.io/" + v.Version, "kind": "WebApp",
			"metadata": map[string]any{"name": "w", "namespace": "apps", "uid": "u-w"}}}
		if _, err := dyn.Resource(v).Namespace("apps").Create(context.Background(), o, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	dyn.PrependReactor("list", "webapps", func(a clienttesting.Action) (bool, runtime.Object, error) {
		if e.listErr != nil {
			return true, nil, e.listErr
		}
		if !e.served[a.GetResource().Version] {
			return true, nil, apierrors.NewNotFound(schema.GroupResource{Group: CompositionGroup, Resource: "webapps"}, "")
		}
		return false, nil, nil
	})
	e.setServed(versions...)
	e.k = NewKubeChild(e.cs, dyn, e.cs.Discovery())
	return e
}

// setServed changes what the child serves: its discovery and what its listing answers for.
func (e *versionEnv) setServed(versions ...string) {
	e.served = map[string]bool{}
	e.cs.Resources = nil
	for _, v := range versions {
		e.served[v] = true
		e.cs.Resources = append(e.cs.Resources, &metav1.APIResourceList{GroupVersion: "composition.krateo.io/" + v,
			APIResources: []metav1.APIResource{{Name: "webapps", Kind: "WebApp", Namespaced: true, Verbs: []string{"list"}}}})
	}
}

// discoveries counts the calls that read the child's group list (a fresh discovery).
func (e *versionEnv) discoveries() int {
	n := 0
	for _, a := range e.cs.Actions() {
		if a.GetResource().Resource == "group" {
			n++
		}
	}
	return n
}

func TestAServedVersionRemovedBetweenTwoSnapshotsIsReadAtTheNextOne(t *testing.T) {
	e := newVersionEnv(t, "v1-0-0")
	ctx := context.Background()
	if cs, err := e.k.Compositions(ctx); err != nil || len(cs) != 1 || cs[0].GetAPIVersion() != "composition.krateo.io/v1-0-0" {
		t.Fatalf("first snapshot: %v %v", cs, err)
	}
	e.setServed("v1-0-1") // the older version is no longer served; the cached discovery still names it
	cs, err := e.k.Compositions(ctx)
	if err != nil || len(cs) != 1 || cs[0].GetAPIVersion() != "composition.krateo.io/v1-0-1" {
		t.Fatalf("the snapshot after the version was removed did not read the new one: %v %v", cs, err)
	}
	before := e.discoveries()
	if _, err := e.k.Compositions(ctx); err != nil {
		t.Fatal(err)
	}
	if e.discoveries() != before {
		t.Errorf("a snapshot that needs no retry read the discovery again")
	}
}

func TestAKindThatIsReallyGoneRetriesOnceWithAFreshDiscovery(t *testing.T) {
	e := newVersionEnv(t, "v1-0-0")
	ctx := context.Background()
	if _, err := e.k.Compositions(ctx); err != nil {
		t.Fatal(err)
	}
	e.served = map[string]bool{} // the listing answers NotFound for every version, and discovery still names one
	for i := 0; i < 3; i++ {
		before := e.discoveries()
		_, err := e.k.Compositions(ctx)
		var f *Failure
		if !errors.As(err, &f) || f.Class != showback.StatusUnreachable {
			t.Fatalf("a kind that is gone must stay a failure of class unreachable, got %v", err)
		}
		if d := e.discoveries() - before; d != 1 {
			t.Errorf("snapshot %d: %d discovery calls, want exactly one extra", i, d)
		}
	}
}

func TestOtherListingErrorsNeverRetry(t *testing.T) {
	for name, tc := range map[string]struct {
		err   error
		class string
	}{
		"forbidden": {apierrors.NewForbidden(schema.GroupResource{Resource: "webapps"}, "", errors.New("no")), showback.StatusForbiddenKind},
		"timeout":   {context.DeadlineExceeded, showback.StatusUnreachable},
		"server":    {apierrors.NewInternalError(errors.New("boom")), showback.StatusUnreachable},
	} {
		t.Run(name, func(t *testing.T) {
			e := newVersionEnv(t, "v1-0-0")
			ctx := context.Background()
			if _, err := e.k.Compositions(ctx); err != nil {
				t.Fatal(err)
			}
			e.listErr = tc.err
			before := e.discoveries()
			_, err := e.k.Compositions(ctx)
			var f *Failure
			if !errors.As(err, &f) || f.Class != tc.class {
				t.Fatalf("got %v, want class %s", err, tc.class)
			}
			if d := e.discoveries() - before; d != 0 {
				t.Errorf("%d discovery calls after a %s error; it must not retry", d, name)
			}
		})
	}
}
