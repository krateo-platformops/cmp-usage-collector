package openstack_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
)

var rd = openstack.Reader{Username: "krateo-usage-reader", DomainID: "default", Role: "reader"}

func healthy() *openstacktest.Fake {
	f := openstacktest.New("admin", "s3cret")
	f.Projects = []openstacktest.Project{
		{ID: "p-admin", Name: "admin"},
		{ID: "p-web", Name: "web", Tags: []string{"env:prod", "team:core", "bare"}, Instances: 2, Cores: 4, RAMMiB: 8192, StorageGiB: 40, FloatingIP: 1},
	}
	f.VCPUs, f.MemoryMB, f.PoolsGiB = 64, 262144, []float64{500, 250}
	return f
}

// identityMapper accepts only the fake's own base URL, as the real mapper accepts only the
// child's own synced Services.
func identityMapper(base string) openstack.Mapper {
	return func(raw string) (string, error) {
		if !strings.HasPrefix(raw, base) {
			return "", fmt.Errorf("endpoint %q not allowed", raw)
		}
		return raw, nil
	}
}

func adminCreds(f *openstacktest.Fake) openstack.Credentials {
	return openstack.Credentials{AuthURL: f.Base() + "/keystone/v3", Username: "admin", Password: "s3cret",
		UserDomainName: "default", ProjectName: "admin", ProjectDomainName: "default"}
}

// bootstrapped runs the admin bootstrap and returns the reader credential.
func bootstrapped(t *testing.T, f *openstacktest.Fake, c *openstack.Client) openstack.Credentials {
	t.Helper()
	if _, err := c.Bootstrap(context.Background(), adminCreds(f), rd, "reader-pw"); err != nil {
		t.Fatal(err)
	}
	return openstack.Credentials{AuthURL: f.Base() + "/keystone/v3", Username: rd.Username, Password: "reader-pw", UserDomainID: "default"}
}

func index(r openstack.Result) map[string]openstack.Sample {
	m := map[string]openstack.Sample{}
	for _, s := range r.Samples {
		m[s.ResourceID+"/"+s.Metric] = s
	}
	return m
}

func TestReaderCollectsUsageNotCapacity(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	res, err := c.Collect(context.Background(), bootstrapped(t, f, c))
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Failures) != 0 {
		t.Fatalf("unexpected failures: %v", res.Failures)
	}
	if res.Projects != 2 {
		t.Fatalf("reader sees %d projects, want 2 (inherited grant)", res.Projects)
	}
	got := index(res)
	want := map[string]struct {
		q    float64
		unit string
	}{
		"p-web/instances.count":      {2, "count"},
		"p-web/vcpu.used":            {4, "cores"},
		"p-web/ram.used":             {8192, "MiB"},
		"p-web/storage.used":         {40, "GiB"},
		"p-web/floating_ips.count":   {1, "count"},
		"p-admin/vcpu.used":          {0, "cores"},
		"p-admin/floating_ips.count": {0, "count"},
	}
	for k, w := range want {
		s, ok := got[k]
		if !ok {
			t.Errorf("missing sample %s", k)
			continue
		}
		if s.Quantity != w.q || s.Unit != w.unit {
			t.Errorf("%s = %v %s, want %v %s", k, s.Quantity, s.Unit, w.q, w.unit)
		}
	}
	if len(res.Samples) != 10 {
		t.Errorf("got %d samples, want 10 (2 projects x 5; no capacity for a reader)", len(res.Samples))
	}
	if tags := got["p-web/vcpu.used"].Tags; tags["env"] != "prod" || tags["bare"] != "" {
		t.Errorf("tags not split like the emitter: %v", tags)
	}
	if strings.Join(res.Forbidden, ",") != "nova.hypervisor_statistics,cinder.pools" {
		t.Errorf("capacity calls not reported as forbidden: %v", res.Forbidden)
	}
	// Every OpenStack read after the bootstrap was the reader's.
	for _, l := range f.Audit {
		if strings.HasPrefix(l, "admin ") && (strings.Contains(l, "/nova/") || strings.Contains(l, "/cinder/") || strings.Contains(l, "/neutron/")) {
			t.Errorf("admin made a usage read: %s", l)
		}
	}
}

// The matrix of docs/design.md, against the role-enforcing fake.
func TestProbeMatrix(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	probe := c.Probe(context.Background(), bootstrapped(t, f, c))
	want := map[string]int{
		"keystone.auth_unscoped":           200,
		"keystone.auth_projects":           200,
		"keystone.list_projects":           403,
		"keystone.auth_project_scoped":     200,
		"nova.limits_own_project":          200,
		"nova.limits_other_project":        403,
		"nova.hypervisor_statistics":       403,
		"cinder.quota_usage_own_project":   200,
		"cinder.quota_usage_other_project": 403,
		"cinder.scheduler_pools":           403,
		"neutron.floatingips_own_project":  200,
	}
	if len(probe) != len(want) {
		t.Fatalf("probe has %d calls, want %d: %+v", len(probe), len(want), probe)
	}
	for _, p := range probe {
		if p.Status != want[p.Name] {
			t.Errorf("%s: HTTP %d, want %d", p.Name, p.Status, want[p.Name])
		}
		if p.Allowed != p.Expected {
			t.Errorf("%s: allowed=%v but the upstream defaults say %v", p.Name, p.Allowed, p.Expected)
		}
	}
}

func TestProbeSeesAnOverprivilegedReader(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	cr := bootstrapped(t, f, c)
	f.GrantDirect(rd.Username, "p-admin", "admin") // what a tenant admin could do
	over := 0
	for _, p := range c.Probe(context.Background(), cr) {
		if p.Allowed && !p.Expected {
			over++
		}
	}
	if over == 0 {
		t.Fatal("an admin-granted reader looks like a plain reader")
	}
}

func TestBootstrapIsRepeatableAndRevokesOldPassword(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	old := bootstrapped(t, f, c)
	if _, err := c.Bootstrap(context.Background(), adminCreds(f), rd, "new-pw"); err != nil {
		t.Fatal(err)
	}
	if err := c.Authenticate(context.Background(), old); !errors.Is(err, openstack.ErrInvalidCredential) {
		t.Fatalf("old password still valid after rotation: %v", err)
	}
	nw := old
	nw.Password = "new-pw"
	if err := c.Authenticate(context.Background(), nw); err != nil {
		t.Fatal(err)
	}
	if g := f.InheritedGrants(); len(g) != 1 || g[0] != "krateo-usage-reader:default:reader" {
		t.Fatalf("grants: %v", g)
	}
}

func TestBootstrapCoversEveryDomainAtThatTime(t *testing.T) {
	f := healthy()
	defer f.Close()
	f.Domains = []string{"default", "d2"}
	f.Projects = append(f.Projects, openstacktest.Project{ID: "p-d2", Name: "other", DomainID: "d2", Cores: 2})
	c := &openstack.Client{Map: identityMapper(f.Base())}
	res, err := c.Collect(context.Background(), bootstrapped(t, f, c))
	if err != nil || res.Projects != 3 {
		t.Fatalf("want 3 projects over 2 domains, got %d (%v)", res.Projects, err)
	}
	// A domain created after the bootstrap is NOT covered until the next one (rotation).
	f.Domains = append(f.Domains, "d3")
	f.Projects = append(f.Projects, openstacktest.Project{ID: "p-d3", Name: "late", DomainID: "d3"})
	cr := openstack.Credentials{AuthURL: f.Base() + "/keystone/v3", Username: rd.Username, Password: "reader-pw", UserDomainID: "default"}
	if res, _ := c.Collect(context.Background(), cr); res.Projects != 3 {
		t.Fatalf("a new domain was covered without a bootstrap: %d", res.Projects)
	}
	cr = bootstrapped(t, f, c)
	if res, _ := c.Collect(context.Background(), cr); res.Projects != 4 {
		t.Fatalf("re-bootstrap did not cover the new domain: %d", res.Projects)
	}
}

func TestBootstrapWithNonAdminFails(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	cr := bootstrapped(t, f, c)
	cr.ProjectName, cr.ProjectDomainName = "web", "default"
	if _, err := c.Bootstrap(context.Background(), cr, openstack.Reader{Username: "x", DomainID: "default", Role: "reader"}, "pw"); !errors.Is(err, openstack.ErrBootstrap) {
		t.Fatalf("a reader could bootstrap: %v", err)
	}
}

func TestCollectPartialNeverZeroFills(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	cr := bootstrapped(t, f, c)
	f.SetFail("/cinder", http.StatusInternalServerError)
	f.SetFail("/neutron", http.StatusServiceUnavailable)
	res, err := c.Collect(context.Background(), cr)
	if err != nil {
		t.Fatal(err)
	}
	got := index(res)
	for _, k := range []string{"p-web/storage.used", "p-admin/storage.used", "p-web/floating_ips.count", "p-admin/floating_ips.count"} {
		if _, ok := got[k]; ok {
			t.Errorf("%s was written although its API failed", k)
		}
	}
	if _, ok := got["p-web/vcpu.used"]; !ok {
		t.Error("the Nova half was dropped with the failing Cinder half")
	}
	// 2 projects x (cinder quota + neutron) + cinder pools (a 500, not a policy refusal) = 5.
	if len(res.Failures) != 5 {
		t.Fatalf("want 5 failures, got %v", res.Failures)
	}
}

func TestCollectMissingFieldIsFailureNotZero(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	cr := bootstrapped(t, f, c)
	f.Omit["totalCoresUsed"] = true
	res, err := c.Collect(context.Background(), cr)
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range []string{"instances.count", "vcpu.used", "ram.used"} {
		if _, ok := index(res)["p-web/"+m]; ok {
			t.Errorf("%s written from an incomplete Nova answer", m)
		}
	}
	if len(res.Failures) != 2 || !strings.Contains(res.Failures[0].Err.Error(), "totalCoresUsed missing") {
		t.Fatalf("want the missing field reported per project, got %v", res.Failures)
	}
}

func TestCollectRefusesForeignCatalogEndpoint(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	cr := bootstrapped(t, f, c)
	f.CatalogOverride["compute"] = "http://showback.krateo-system.svc:8080"
	res, err := c.Collect(context.Background(), cr)
	if err != nil {
		t.Fatal(err)
	}
	if f.CallCount("/nova") != 0 {
		t.Fatal("the collector followed a refused endpoint")
	}
	found := false
	for _, fl := range res.Failures {
		if fl.Scope == "catalog.compute" {
			found = true
		}
	}
	if !found {
		t.Fatalf("a refused endpoint was not reported: %v", res.Failures)
	}
}

func TestInvalidCredentialIsDistinctFromUnreachable(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	cr := bootstrapped(t, f, c)
	cr.Password = "wrong"
	if err := c.Authenticate(context.Background(), cr); !errors.Is(err, openstack.ErrInvalidCredential) {
		t.Fatalf("want ErrInvalidCredential, got %v", err)
	}
	f.SetFail("/keystone", http.StatusServiceUnavailable)
	cr.Password = "reader-pw"
	err := c.Authenticate(context.Background(), cr)
	if errors.Is(err, openstack.ErrInvalidCredential) || !errors.Is(err, openstack.ErrAuth) {
		t.Fatalf("a Keystone outage looks like an invalid credential: %v", err)
	}
}

func TestCollectAuthURLRefused(t *testing.T) {
	f := healthy()
	defer f.Close()
	cr := adminCreds(f)
	cr.AuthURL = "http://kubernetes.default.svc/v3"
	if _, err := (&openstack.Client{Map: identityMapper(f.Base())}).Collect(context.Background(), cr); !errors.Is(err, openstack.ErrAuth) {
		t.Fatalf("a foreign auth URL was followed: %v", err)
	}
	if f.CallCount("/keystone") != 0 {
		t.Fatal("contacted keystone through a refused URL")
	}
}

func TestCredentialsFromOpenRC(t *testing.T) {
	if _, err := openstack.CredentialsFromOpenRC(map[string][]byte{"OS_AUTH_URL": []byte("http://k:5000/v3"), "OS_USERNAME": []byte("admin")}); err == nil || !strings.Contains(err.Error(), "OS_PASSWORD") {
		t.Fatalf("missing password not reported: %v", err)
	}
	c, err := openstack.CredentialsFromOpenRC(map[string][]byte{"OS_AUTH_URL": []byte("http://k:5000/v3\n"), "OS_USERNAME": []byte("admin"), "OS_PASSWORD": []byte("p")})
	if err != nil {
		t.Fatal(err)
	}
	if c.ProjectName != "admin" || c.UserDomainName != "default" || c.AuthURL != "http://k:5000/v3" {
		t.Fatalf("emitter defaults not applied: %+v", c)
	}
}

func TestNewPassword(t *testing.T) {
	a, _ := openstack.NewPassword()
	b, _ := openstack.NewPassword()
	if len(a) != 40 || a == b {
		t.Fatalf("weak password generator: %q %q", a, b)
	}
}

// SkipCapacity leaves the capacity calls out altogether: nothing is read, nothing is reported forbidden, and the usage samples are the same.
func TestSkipCapacityReadsUsageOnly(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base())}
	creds := bootstrapped(t, f, c)
	c.SkipCapacity = true
	before := len(f.Audit)
	res, err := c.Collect(context.Background(), creds)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Samples) != 10 || len(res.Forbidden) != 0 || len(res.Failures) != 0 {
		t.Fatalf("samples=%d forbidden=%v failures=%v", len(res.Samples), res.Forbidden, res.Failures)
	}
	for _, l := range f.Audit[before:] {
		if strings.Contains(l, "hypervisor") || strings.Contains(l, "/pools") {
			t.Errorf("a capacity call was made: %s", l)
		}
	}
}
