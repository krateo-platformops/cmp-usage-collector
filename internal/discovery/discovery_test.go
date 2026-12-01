package discovery_test

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

func ns(name string, labels map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

// synced builds the host-side copy vcluster makes of child Service <cns>/<name>.
func synced(hostNS, vc, cns, name string, mutate ...func(*corev1.Service)) *corev1.Service {
	s := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        name + "-x-" + cns + "-x-" + vc,
			Namespace:   hostNS,
			Labels:      map[string]string{discovery.ManagedByLabel: vc, "vcluster.loft.sh/namespace": cns},
			Annotations: map[string]string{discovery.ObjectNameAnnot: name, discovery.ObjectNamespaceAnnot: cns},
		},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": name, discovery.ManagedByLabel: vc}},
	}
	for _, m := range mutate {
		m(s)
	}
	return s
}

func opts() discovery.Options {
	return discovery.Options{KeystoneService: "keystone-api", ChildClusterDomain: "cluster.local", HostClusterDomain: "cluster.local"}
}

func world(objs ...client.Object) client.Reader {
	return fake.NewClientBuilder().WithObjects(objs...).Build()
}

func TestDiscoverTenantFromParentLabelOnly(t *testing.T) {
	c := world(
		ns("alice", map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: "alice"}),
		ns("tenant-bob", map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: "bob"}),
		ns("nolabel", map[string]string{discovery.TenantLabel: "true"}),
		ns("krateo-system", nil),
		synced("alice", "acme", "openstack", "keystone-api"),
		synced("alice", "acme", "openstack", "nova-api"),
		synced("alice", "acme", "kube-system", "kube-dns"),
		// A child Service *named* like another tenant changes nothing.
		synced("tenant-bob", "bobvc", "bob-openstack", "keystone-api", func(s *corev1.Service) {
			s.Labels["krateo.io/tenant-user"] = "alice"
		}),
		synced("krateo-system", "x", "openstack", "keystone-api"), // not a tenant namespace
		synced("nolabel", "y", "openstack", "keystone-api"),
	)
	children, skipped, err := discovery.Discover(context.Background(), c, opts())
	if err != nil {
		t.Fatal(err)
	}
	if len(children) != 2 {
		t.Fatalf("want 2 children, got %+v", children)
	}
	a, b := children[0], children[1]
	if a.Tenant != "alice" || a.HostNamespace != "alice" || a.VCluster != "acme" || len(a.Installs) != 1 || a.Installs[0].Namespace != "openstack" {
		t.Errorf("alice child wrong: %+v", a)
	}
	if b.Tenant != "bob" || b.HostNamespace != "tenant-bob" || b.Installs[0].Namespace != "bob-openstack" {
		t.Errorf("bob child wrong (tenant must come from the namespace label): %+v", b)
	}
	if len(skipped) != 1 || skipped[0].Namespace != "nolabel" {
		t.Errorf("unlabelled tenant namespace not reported: %+v", skipped)
	}
}

func TestMapper(t *testing.T) {
	c := world(
		ns("alice", map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: "alice"}),
		ns("bob", map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: "bob"}),
		synced("alice", "acme", "openstack", "keystone-api"),
		synced("alice", "acme", "openstack", "nova-api"),
		synced("alice", "acme", "openstack", "rogue-endpoints", func(s *corev1.Service) { s.Spec.Selector = nil }),
		synced("alice", "acme", "openstack", "rogue-alias", func(s *corev1.Service) {
			s.Spec.Type = corev1.ServiceTypeExternalName
			s.Spec.ExternalName = "showback.krateo-system.svc.cluster.local"
		}),
		synced("bob", "bobvc", "openstack", "cinder-api"),
	)
	children, _, err := discovery.Discover(context.Background(), c, opts())
	if err != nil {
		t.Fatal(err)
	}
	var alice discovery.Child
	for _, ch := range children {
		if ch.Tenant == "alice" {
			alice = ch
		}
	}
	m := alice.Mapper()
	ok := map[string]string{
		"http://keystone-api.openstack.svc.cluster.local:5000/v3": "http://keystone-api-x-openstack-x-acme.alice.svc.cluster.local:5000/v3",
		"http://keystone-api.openstack.svc:5000/v3":               "http://keystone-api-x-openstack-x-acme.alice.svc.cluster.local:5000/v3",
		"http://nova-api.openstack:8774/v2.1":                     "http://nova-api-x-openstack-x-acme.alice.svc.cluster.local:8774/v2.1",
		"http://NOVA-API.openstack.svc.cluster.local./v2.1":       "http://nova-api-x-openstack-x-acme.alice.svc.cluster.local/v2.1",
	}
	for in, want := range ok {
		got, err := m(in)
		if err != nil || got != want {
			t.Errorf("map(%s) = %q, %v; want %q", in, got, err, want)
		}
	}
	refused := []string{
		"http://cinder-api.openstack.svc.cluster.local:8776/v3", // bob's service, not alice's
		"http://showback.krateo-system.svc.cluster.local:8080",  // a parent Service
		"http://10.96.0.1:443/",                                 // an IP
		"https://keystone.example.com/v3",                       // a public name
		"http://rogue-endpoints.openstack.svc.cluster.local/",   // selector-less: arbitrary endpoints
		"http://rogue-alias.openstack.svc.cluster.local/",       // ExternalName alias
		"file:///etc/passwd",
		"http://keystone-api/v3", // no namespace: ambiguous
	}
	for _, in := range refused {
		if got, err := m(in); err == nil {
			t.Errorf("map(%s) = %q, want refusal", in, got)
		}
	}
	host, sn := alice.APIServer()
	if host != "https://acme.alice.svc.cluster.local:443" || sn != "acme.alice" {
		t.Errorf("APIServer() = %s %s", host, sn)
	}
	if !strings.HasPrefix(alice.Key(alice.Installs[0]), "alice/acme/") {
		t.Errorf("key %s", alice.Key(alice.Installs[0]))
	}
}
