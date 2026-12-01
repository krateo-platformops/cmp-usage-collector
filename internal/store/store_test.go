package store_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

const ns = "cmp-usage-readers"

var (
	alice = store.Key{HostNamespace: "alice", VCluster: "acme", InstallNamespace: "openstack"}
	bob   = store.Key{HostNamespace: "bob", VCluster: "acme", InstallNamespace: "openstack"}
)

func newStore(objs ...client.Object) (*store.SecretStore, client.Client) {
	c := fake.NewClientBuilder().WithObjects(objs...).Build()
	return &store.SecretStore{Reader: c, Writer: c, Namespace: ns}, c
}

func TestNameIsStableValidAndDistinct(t *testing.T) {
	a, b := store.Name(alice), store.Name(bob)
	if a == b {
		t.Fatalf("two installations share a name: %s", a)
	}
	if store.Name(alice) != a {
		t.Fatal("name is not deterministic")
	}
	long := store.Key{HostNamespace: strings.Repeat("n", 63), VCluster: strings.Repeat("v", 63), InstallNamespace: strings.Repeat("i", 63)}
	if n := store.Name(long); len(n) > 63 || !strings.HasPrefix(n, "cuc-reader-") {
		t.Fatalf("name %q is not a bounded, prefixed DNS label", n)
	}
	// The separator keeps ("ab","c") and ("a","bc") apart.
	if store.Name(store.Key{HostNamespace: "ab", VCluster: "c", InstallNamespace: "x"}) == store.Name(store.Key{HostNamespace: "a", VCluster: "bc", InstallNamespace: "x"}) {
		t.Fatal("parts are not separated in the hash")
	}
}

func TestGetMissingPutCreateUpdate(t *testing.T) {
	s, c := newStore()
	ctx := context.Background()
	if _, _, err := s.Get(ctx, alice); !errors.Is(err, store.ErrMissing) {
		t.Fatalf("want ErrMissing, got %v", err)
	}
	for _, pw := range []string{"one", "two"} { // create, then update
		if err := s.Put(ctx, alice, map[string][]byte{"OS_PASSWORD": []byte(pw)}, map[string]string{"cmp.krateo.io/rotated-at": pw}); err != nil {
			t.Fatal(err)
		}
	}
	data, ann, err := s.Get(ctx, alice)
	if err != nil || string(data["OS_PASSWORD"]) != "two" || ann["cmp.krateo.io/rotated-at"] != "two" {
		t.Fatalf("not replaced: %v %v %v", data, ann, err)
	}
	var sec corev1.Secret
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: store.Name(alice)}, &sec); err != nil {
		t.Fatal(err)
	}
	if sec.Labels[store.LabelManagedBy] != store.ManagedByValue || sec.Labels[store.LabelComponent] != store.ComponentValue ||
		sec.Annotations[store.AnnHostNS] != "alice" || sec.Annotations[store.AnnVCluster] != "acme" || sec.Annotations[store.AnnInstallNS] != "openstack" {
		t.Fatalf("identity not recorded: labels %v annotations %v", sec.Labels, sec.Annotations)
	}
	if _, _, err := s.Get(ctx, bob); !errors.Is(err, store.ErrMissing) {
		t.Fatalf("another installation must not see alice's credential: %v", err)
	}
}

// A Secret at the name whose annotations name another installation is never handed out.
func TestForeignSecretAtTheNameIsMissing(t *testing.T) {
	s, _ := newStore(&corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: store.Name(alice), Namespace: ns,
			Annotations: map[string]string{store.AnnHostNS: "mallory", store.AnnVCluster: "acme", store.AnnInstallNS: "openstack"}},
		Data: map[string][]byte{"OS_PASSWORD": []byte("not-alices")},
	})
	if _, _, err := s.Get(context.Background(), alice); !errors.Is(err, store.ErrMissing) {
		t.Fatalf("want ErrMissing for a foreign Secret, got %v", err)
	}
}
