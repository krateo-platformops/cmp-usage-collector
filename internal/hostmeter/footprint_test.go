package hostmeter

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// footprintRun drives one window of a tenant whose _platform usage is 2.1 cores and 2.125 GiB
// (a 2-core control plane plus a platform-indexed pod), split over two namespaces, and returns
// what was posted, the metrics and the log lines.
func footprintRun(t *testing.T, fp Footprint) ([]showback.UsageRecord, *Metrics, []string) {
	t.Helper()
	start := t0.Add(-time.Hour)
	pods := []corev1.Pod{
		ctrPod("t-alice", "vc-0", false, start, time.Time{}, "2", "2Gi", [2]string{"c", imgID(dZ)}),
		ctrPod("t-alice2", "pplat", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dP)}),
		ctrPod("t-bob", "vc-0", false, start, time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dZ)}),
	}
	fc := &fakeCluster{tenants: map[string]string{"t-alice": "alice", "t-alice2": "alice", "t-bob": "bob"}, pods: pods, index: baseIndex()}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	r.Cfg.Footprint = fp
	r.Metrics = NewMetrics(nil)
	var logs []string
	r.Log = funcr.New(func(prefix, args string) { logs = append(logs, prefix+args) }, funcr.Options{})
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	return sink.all(), r.Metrics, logs
}

func TestFootprintFlagsATenantAboveFactor(t *testing.T) {
	_, m, logs := footprintRun(t, Footprint{Enabled: true, CPUCores: 1, MemoryGiB: 4, Factor: 1.5})
	// alice: 2.1 cores over two namespaces / 1 = 2.1 > 1.5; 2.125 GiB / 4 = 0.53 <= 1.5.
	near(t, testutil.ToFloat64(m.fpRatio.WithLabelValues("alice", "cpu")), 2.1, "alice cpu ratio")
	near(t, testutil.ToFloat64(m.fpRatio.WithLabelValues("alice", "memory")), 2.125/4, "alice memory ratio")
	// bob: 0.5 cores, 1 GiB: below the factor.
	near(t, testutil.ToFloat64(m.fpRatio.WithLabelValues("bob", "cpu")), 0.5, "bob cpu ratio")
	near(t, testutil.ToFloat64(m.fpExceeded.WithLabelValues("cpu")), 1, "exceeded cpu windows")
	if testutil.CollectAndCount(m.fpExceeded) != 1 {
		t.Fatal("only cpu of alice exceeded")
	}
	var marked []string
	for _, l := range logs {
		if strings.Contains(l, FootprintMarker) {
			marked = append(marked, l)
		}
	}
	if len(marked) != 1 || !strings.Contains(marked[0], "tenant=alice resource=cpu") {
		t.Fatalf("marker lines: %q", marked)
	}
}

func TestFootprintNeverChangesBilling(t *testing.T) {
	off, _, _ := footprintRun(t, Footprint{})
	on, _, _ := footprintRun(t, Footprint{Enabled: true, CPUCores: 0.1, MemoryGiB: 0.1, Factor: 1})
	if len(off) == 0 || !reflect.DeepEqual(off, on) {
		t.Fatalf("posted records differ with the footprint check on:\n%v\n%v", off, on)
	}
}

func TestFootprintOffIsSilent(t *testing.T) {
	for _, fp := range []Footprint{{}, {Enabled: true, CPUCores: 0, MemoryGiB: 1, Factor: 1.5}} {
		_, m, logs := footprintRun(t, fp)
		if n := testutil.CollectAndCount(m.fpRatio) + testutil.CollectAndCount(m.fpExceeded); n != 0 {
			t.Fatalf("%+v: %d series", fp, n)
		}
		for _, l := range logs {
			if strings.Contains(l, FootprintMarker) {
				t.Fatalf("%+v: marker logged", fp)
			}
		}
	}
}
