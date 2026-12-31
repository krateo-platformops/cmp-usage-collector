package openstack_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
)

func listing(t *testing.T, most int, change func(f *openstacktest.Fake, p *openstacktest.Project)) (*openstacktest.Fake, map[string]openstack.Listing) {
	t.Helper()
	f := healthy()
	t.Cleanup(f.Close)
	change(f, &f.Projects[1])
	c := &openstack.Client{Map: identityMapper(f.Base()), Resources: &openstack.ResourceOptions{Max: most}}
	res, err := c.Collect(context.Background(), bootstrapped(t, f, c))
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]openstack.Listing{}
	for _, s := range openstack.Services {
		out[s] = res.Listings[openstack.PartKey{ProjectID: "p-web", Service: s}]
	}
	return f, out
}

func servers(n int) []openstacktest.Server {
	var out []openstacktest.Server
	for i := 0; i < n; i++ {
		out = append(out, openstacktest.Server{ID: fmt.Sprintf("srv-%04d", i), VCPUs: 1, RAM: 1})
	}
	return out
}

func TestAListIsReadPageByPageAndNoLinkIsFollowed(t *testing.T) {
	f, l := listing(t, 2000, func(f *openstacktest.Fake, p *openstacktest.Project) { p.Servers = servers(1201) })
	if got := l[openstack.ServiceCompute]; got.Err != nil || got.Over || len(got.Resources) != 1201 {
		t.Fatalf("%d servers, over=%v, %v", len(got.Resources), got.Over, got.Err)
	}
	if n := len(f.AuditLines("/servers/detail")); n != 4 { // three pages of the web project, one of the other
		t.Fatalf("%d list calls, want 4", n)
	}
}

func TestAListAboveTheMaximumStopsThere(t *testing.T) {
	f, l := listing(t, 600, func(f *openstacktest.Fake, p *openstacktest.Project) { p.Servers = servers(5000) })
	if got := l[openstack.ServiceCompute]; !got.Over || len(got.Resources) != 0 {
		t.Fatalf("%+v", got)
	}
	if n := len(f.AuditLines("/servers/detail")); n != 3 {
		t.Fatalf("%d list calls: the rest of the list was read", n)
	}
}

// An id becomes a resource id in the costs: one that is no id, stands twice or is the project's own would replace another row.
func TestAnEntryWithoutAnIDOfItsOwnMakesTheListUnusable(t *testing.T) {
	for name, ids := range map[string][]string{"twice": {"v1", "v1"}, "the project's": {"v1", "p-web"}, "no id": {"v1", ""}, "text": {"v1", "a b\n"}, "long": {strings.Repeat("a", 65)}} {
		_, l := listing(t, 100, func(f *openstacktest.Fake, p *openstacktest.Project) {
			for _, id := range ids {
				p.Volumes = append(p.Volumes, openstacktest.Volume{ID: id, Size: 1})
			}
		})
		if l[openstack.ServiceVolume].Err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	_, l := listing(t, 100, func(f *openstacktest.Fake, p *openstacktest.Project) {
		p.Volumes = []openstacktest.Volume{{ID: "v1", Size: 1}, {ID: "v2", Size: 2}}
	})
	if got := l[openstack.ServiceVolume]; got.Err != nil || len(got.Resources) != 2 || got.Resources[1].Use["storage.used"] != 2 || got.Resources[0].Created.IsZero() {
		t.Fatalf("control: %+v", got)
	}
}

func TestTheProbeAsksForTheListsOnlyWhenTheyAreUsed(t *testing.T) {
	f := healthy()
	defer f.Close()
	c := &openstack.Client{Map: identityMapper(f.Base()), Resources: &openstack.ResourceOptions{Max: 1}}
	seen := map[string]bool{}
	for _, p := range c.Probe(context.Background(), bootstrapped(t, f, c)) {
		seen[p.Name] = p.Allowed && p.Needed
	}
	for _, n := range []string{"nova.servers_own_project", "cinder.volumes_own_project", "cinder.snapshots_own_project"} {
		if !seen[n] {
			t.Errorf("%s: not probed, or refused", n)
		}
	}
}
