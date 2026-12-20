package collector_test

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
)

func (s *sb) sampleLines() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, r := range s.samples {
		out = append(out, fmt.Sprintf("%s %s %s/%s/%s %s=%g %s", r.Minute.Format("15:04"), r.Source, r.Feed, r.Tenant, r.CompositionID, r.Metric, r.Quantity, r.Unit))
	}
	sort.Strings(out)
	return out
}

// With a reader credential, a minute posts the tenant's sum per metric over its projects (feed external, no composition), never a capacity
// row, under the collector's own source; the billing records are not touched.
func TestSamplesPostTheTenantSumPerMetric(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background()) // bootstraps the reader and writes the window
	billing := len(r.sb.records(""))
	adminBefore := adminAuths(r.alice)

	minute := time.Date(2026, 11, 1, 10, 2, 0, 0, time.UTC)
	r.col.SamplesTick(context.Background(), minute)

	got := strings.Join(r.sb.sampleLines(), "\n")
	// alice: web (2 instances, 4 cores, 4096 MiB, 20 GiB, 1 floating IP) + the project named like bob (1, 1, 512, 1, 0) + admin (0)
	for _, want := range []string{
		"10:02 cmp-usage-collector external/alice/ instances.count=3 count",
		"10:02 cmp-usage-collector external/alice/ vcpu.used=5 cores",
		"10:02 cmp-usage-collector external/alice/ ram.used=4608 MiB",
		"10:02 cmp-usage-collector external/alice/ storage.used=21 GiB",
		"10:02 cmp-usage-collector external/alice/ floating_ips.count=1 count",
		"10:02 cmp-usage-collector external/bob/ instances.count=3 count",
		"10:02 cmp-usage-collector external/bob/ vcpu.used=6 cores",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("missing %q in\n%s", want, got)
		}
	}
	if strings.Contains(got, "capacity") {
		t.Errorf("a capacity row was sampled:\n%s", got)
	}
	if n := len(r.sb.records("")); n != billing {
		t.Fatalf("billing records changed: %d -> %d", billing, n)
	}
	if adminAuths(r.alice) != adminBefore {
		t.Fatal("the sample loop read the admin credential")
	}
	if v := testutil.ToFloat64(r.col.Metrics.SamplesPosted); v < 10 {
		t.Errorf("samples_posted_total=%v", v)
	}
}

// A minute is never written from a partial reading, and the loop never bootstraps: with no reader credential it writes nothing and reads
// no admin credential.
func TestSamplesNeverZeroFillAndNeverBootstrap(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	minute := time.Date(2026, 11, 1, 10, 2, 0, 0, time.UTC)
	r.col.SamplesTick(context.Background(), minute) // nothing has bootstrapped a reader yet
	if n := len(r.sb.sampleLines()); n != 0 {
		t.Fatalf("%d samples before a reader credential exists", n)
	}
	if adminAuths(r.alice) != 0 || adminAuths(r.bob) != 0 {
		t.Fatal("the sample loop authenticated as admin")
	}
	if v := testutil.ToFloat64(r.col.Metrics.SamplesSkipped.WithLabelValues("alice", "alice", "acme", "no_reader")); v != 1 {
		t.Errorf("no_reader skipped=%v", v)
	}

	r.col.Tick(context.Background()) // bootstrap
	r.alice.SetFail("/cinder", 500)  // one part of alice's reading fails
	r.col.SamplesTick(context.Background(), minute.Add(time.Minute))
	for _, l := range r.sb.sampleLines() {
		if strings.Contains(l, "/alice/") {
			t.Fatalf("a partial reading was written for alice: %s", l)
		}
	}
	if len(r.sb.sampleLines()) == 0 {
		t.Fatal("bob's complete reading was held back by alice's failure")
	}
	if v := testutil.ToFloat64(r.col.Metrics.SamplesSkipped.WithLabelValues("alice", "alice", "acme", "partial")); v != 1 {
		t.Errorf("partial skipped=%v", v)
	}
}
