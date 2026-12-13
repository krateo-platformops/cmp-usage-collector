package hostmeter

import (
	"reflect"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// claimSet builds a claim set the way the writer stores it: tenant -> blueprint -> digests.
func claimSet(claims map[string]map[string][]string) *blueprintindex.ClaimSet {
	var cms []corev1.ConfigMap
	for tenant, byBP := range claims {
		tc := blueprintindex.NewTenantClaims(tenant)
		for bp, ds := range byBP {
			tc.Merge(bp, ds)
		}
		cm := corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: blueprintindex.TenantClaimsName(tenant), Namespace: blueprintindex.Namespace, ResourceVersion: "1"}}
		tc.Encode(&cm)
		cms = append(cms, cm)
	}
	cs, bad := blueprintindex.BuildClaims(cms)
	if len(bad) > 0 {
		panic(bad)
	}
	return cs
}

// runOne meters one synced pod running digest d for the tenant for a whole window and returns the
// posted records.
func runOne(t *testing.T, tenant string, d string, cs *blueprintindex.ClaimSet, grants map[string]string) []showback.UsageRecord {
	t.Helper()
	p := ctrPod("t-"+tenant, "p", true, t0.Add(-time.Hour), time.Time{}, "100m", "1Mi", [2]string{"c", imgID(d)})
	fc := &fakeCluster{tenants: map[string]string{"t-" + tenant: tenant}, pods: []corev1.Pod{p}, index: baseIndex(), claims: cs}
	if grants != nil {
		fc.grants = ParseGrants(grants)
	}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	return sink.all()
}

func bucketOf(t *testing.T, recs []showback.UsageRecord, tenant string) string {
	t.Helper()
	var got string
	for _, r := range recs {
		if r.Metric == MetricCPU && r.Tenant == tenant {
			if got != "" {
				t.Fatalf("more than one bucket: %q and %q", got, r.Blueprint)
			}
			got = r.Blueprint
		}
	}
	return got
}

func TestTenantClaimAttributesAnUnknownDigest(t *testing.T) {
	cs := claimSet(map[string]map[string][]string{"alice": {"bpx": {dZ}}})
	if got := bucketOf(t, runOne(t, "alice", dZ, cs, nil), "alice"); got != "bpx" {
		t.Fatalf("claimed digest bucket = %q, want bpx", got)
	}
	// The same digest in another tenant is not claimed there.
	if got := bucketOf(t, runOne(t, "bob", dZ, cs, nil), "bob"); got != BlueprintUnattributed {
		t.Fatalf("another tenant's bucket = %q, want %s: claims are tenant-scoped", got, BlueprintUnattributed)
	}
	// No claim at all keeps today's verdict.
	if got := bucketOf(t, runOne(t, "alice", dZ, nil, nil), "alice"); got != BlueprintUnattributed {
		t.Fatalf("no claims bucket = %q", got)
	}
}

func TestHostileClaimsCannotMoveGloballyOwnedDigests(t *testing.T) {
	cases := []struct {
		name   string
		digest string
		claim  string // blueprint the tenant claims it for
		want   string
	}{
		{"platform digest claimed for a blueprint", dP, "bpx", BlueprintPlatform},
		{"another blueprint's digest claimed", dY, "bpx", "bpy"},
		{"adapter digest claimed", dO, "bpx", BlueprintUnattributed}, // adapter-metered: skipped, no row at all
	}
	for _, c := range cases {
		cs := claimSet(map[string]map[string][]string{"alice": {c.claim: {c.digest}}})
		recs := runOne(t, "alice", c.digest, cs, nil)
		got := bucketOf(t, recs, "alice")
		if c.digest == dO {
			if got != "" {
				t.Errorf("%s: adapter digest produced a %q row; the claim must not make it host-metered", c.name, got)
			}
			continue
		}
		if got != c.want {
			t.Errorf("%s: bucket = %q, want %q (the global index wins)", c.name, got, c.want)
		}
	}
}

func TestClaimForADigestInTwoClaimedBlueprintsIsShared(t *testing.T) {
	cs := claimSet(map[string]map[string][]string{"alice": {"bpx": {dZ}, "bpy": {dZ}}})
	if got := bucketOf(t, runOne(t, "alice", dZ, cs, nil), "alice"); got != BlueprintUnattributed {
		t.Fatalf("bucket = %q, want %s", got, BlueprintUnattributed)
	}
}

func TestClaimWithoutGrantIsNotEntitled(t *testing.T) {
	cs := claimSet(map[string]map[string][]string{"alice": {"bpx": {dZ}}})
	recs := runOne(t, "alice", dZ, cs, map[string]string{"bpx.stage": "selected", "bpx.tenants": "bob"})
	if got := bucketOf(t, recs, "alice"); got != BlueprintUnattributed {
		t.Fatalf("bucket = %q: a claim must not bypass the rollout grant", got)
	}
	for _, r := range recs {
		if r.Metric == MetricActive {
			t.Fatal("blueprint fee emitted without a grant")
		}
	}
}

func TestClaimOnAnUnsyncedPodIsIgnored(t *testing.T) {
	cs := claimSet(map[string]map[string][]string{"alice": {"bpx": {dZ}}})
	p := ctrPod("t-alice", "vc-0", false, t0.Add(-time.Hour), time.Time{}, "100m", "1Mi", [2]string{"c", imgID(dZ)})
	fc := &fakeCluster{tenants: map[string]string{"t-alice": "alice"}, pods: []corev1.Pod{p}, index: baseIndex(), claims: cs}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	if got := bucketOf(t, sink.all(), "alice"); got != BlueprintPlatform {
		t.Fatalf("host-side control plane bucket = %q", got)
	}
}

// A claim that lands while the window is still open attributes that window (classification is per
// tick, and the window is computed at close from the last verdict); a window that has closed is
// never re-attributed.
func TestClaimMidWindowAttributesOpenWindowNeverAClosedOne(t *testing.T) {
	p := ctrPod("t-alice", "p", true, t0.Add(-time.Hour), time.Time{}, "100m", "1Mi", [2]string{"c", imgID(dZ)})
	fc := &fakeCluster{tenants: map[string]string{"t-alice": "alice"}, pods: []corev1.Pod{p}, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	// Window 1 ([t0, t0+5m)) runs without a claim for four minutes ...
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(4*time.Minute))
	// ... then the claim lands before the window closes (end + grace = 5m30s).
	fc.claims = claimSet(map[string]map[string][]string{"alice": {"bpx": {dZ}}})
	drive(r, &clock, t0.Add(4*time.Minute+30*time.Second), t0.Add(5*time.Minute+40*time.Second))
	w1 := sink.all()
	if len(w1) == 0 {
		t.Fatal("window 1 not written")
	}
	for _, rec := range w1 {
		if rec.WindowStart.Equal(t0) && rec.Metric == MetricCPU && rec.Blueprint != "bpx" {
			t.Fatalf("window 1 request quantity is in %q; the late claim should attribute the open window", rec.Blueprint)
		}
	}
	// Remove the claim and keep metering: window 1 was posted and is never re-sent or changed.
	n := len(sink.all())
	fc.claims = nil
	drive(r, &clock, t0.Add(6*time.Minute), t0.Add(10*time.Minute+40*time.Second))
	for _, rec := range sink.all()[:n] {
		if rec.WindowStart.Equal(t0) && rec.Metric == MetricCPU && rec.Blueprint != "bpx" {
			t.Fatal("a closed window changed")
		}
	}
	var again int
	for _, rec := range sink.all()[n:] {
		if rec.WindowStart.Equal(t0) {
			again++
		}
	}
	if again != 0 {
		t.Fatalf("window 1 was re-posted %d times", again)
	}
}

func TestClaimsAreDeterministic(t *testing.T) {
	cs := func() *blueprintindex.ClaimSet {
		return claimSet(map[string]map[string][]string{
			"alice": {"bpx": {dZ, dX}, "bpy": {dZ}},
			"bob":   {"bpx": {dZ}},
		})
	}
	a, b := cs(), cs()
	if a.Version == "" || a.Version != b.Version {
		t.Fatalf("claim set version unstable: %q vs %q", a.Version, b.Version)
	}
	if !reflect.DeepEqual(a.Lookup("alice", dZ), b.Lookup("alice", dZ)) || !reflect.DeepEqual(a.Lookup("alice", dZ), []string{"bpx", "bpy"}) {
		t.Fatalf("lookup order: %v", a.Lookup("alice", dZ))
	}
	first := runOne(t, "bob", dZ, cs(), nil)
	for i := 0; i < 5; i++ {
		if again := runOne(t, "bob", dZ, cs(), nil); !reflect.DeepEqual(first, again) {
			t.Fatalf("run %d differs:\n%+v\n%+v", i, first, again)
		}
	}
	if first[0].Tags["index_version"] == "" {
		t.Fatal("index_version tag missing")
	}
}
