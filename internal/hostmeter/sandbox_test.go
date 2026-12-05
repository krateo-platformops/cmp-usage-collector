package hostmeter

import (
	"strings"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

const (
	approved = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	other    = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func sbxRecords() map[string]blueprintindex.Record {
	return map[string]blueprintindex.Record{
		"bpx":       {Approved: approved, Metering: blueprintindex.ModeHost, Valid: true},
		"openstack": {Approved: approved, Metering: blueprintindex.ModeAdapter, Valid: true},
		"pending":   {Metering: blueprintindex.ModeHost, Valid: true}, // no approved digest yet
	}
}

// runSandbox meters one sandbox run namespace (one 500m pod, not synced, as in a real run) for a
// window and returns what showback receives, the metric registry and the log lines.
func runSandbox(t *testing.T, run SandboxRun, records map[string]blueprintindex.Record) ([]showback.UsageRecord, *Metrics, []string) {
	t.Helper()
	p := ctrPod("bp-sbx-r1", "probe", false, t0.Add(-time.Hour), time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dZ)})
	fc := &fakeCluster{tenants: map[string]string{}, pods: []corev1.Pod{p}, index: baseIndex(),
		runs: map[string]SandboxRun{"bp-sbx-r1": run}, records: records}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	var logs []string
	r.Log = funcr.New(func(prefix, args string) { logs = append(logs, args) }, funcr.Options{})
	r.Metrics = NewMetrics(prometheus.NewRegistry())
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
	return sink.all(), r.Metrics, logs
}

func sbxRun(digest string) SandboxRun {
	return SandboxRun{Tenant: "sandbox-test", Blueprint: "bpx", Digest: digest}
}

func TestSandboxDigestMatchAttributesToBlueprint(t *testing.T) {
	recs, m, logs := runSandbox(t, sbxRun(approved), sbxRecords())
	near(t, find(recs, "bp-sbx-r1/bpx", MetricCPU).Quantity, 0.5, "cpu")
	near(t, find(recs, "bp-sbx-r1/bpx", MetricMemory).Quantity, 1, "memory")
	near(t, find(recs, "bp-sbx-r1/bpx", MetricActive).Quantity, 1, "blueprint.active")
	for _, rec := range recs {
		if rec.Tenant != "sandbox-test" || rec.Blueprint != "bpx" {
			t.Fatalf("a matching run produced %+v", rec)
		}
	}
	if n := testutil.CollectAndCount(m.sbxRefused); n != 0 {
		t.Fatalf("a match was counted as a refusal (%d series)", n)
	}
	if len(logs) != 0 {
		t.Fatalf("a match logged: %v", logs)
	}
}

func TestSandboxDigestRefusals(t *testing.T) {
	cases := []struct {
		name, digest, reason string
		bp                   string
	}{
		{"absent", "", RefusedAbsent, "bpx"},
		{"wrong prefix", "sha512:" + strings.Repeat("a", 64), RefusedMalformed, "bpx"},
		{"no prefix", strings.Repeat("a", 64), RefusedMalformed, "bpx"},
		{"uppercase hex", "sha256:" + strings.Repeat("A", 64), RefusedMalformed, "bpx"},
		{"short", "sha256:" + strings.Repeat("a", 63), RefusedMalformed, "bpx"},
		{"long", "sha256:" + strings.Repeat("a", 65), RefusedMalformed, "bpx"},
		{"mismatch", other, RefusedMismatch, "bpx"},
		{"record has no approved digest", approved, RefusedMismatch, "pending"},
		{"no record", approved, RefusedMismatch, "ghost"},
		{"no blueprint label", approved, RefusedMismatch, ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			run := SandboxRun{Tenant: "sandbox-test", Blueprint: c.bp, Digest: c.digest}
			recs, m, logs := runSandbox(t, run, sbxRecords())
			if len(recs) == 0 {
				t.Fatal("a refused run was dropped, not billed")
			}
			// Not attributed to the blueprint, billed as _unattributed: same quantity, other bucket.
			near(t, find(recs, "bp-sbx-r1/_unattributed", MetricCPU).Quantity, 0.5, "cpu")
			near(t, find(recs, "bp-sbx-r1/_unattributed", MetricMemory).Quantity, 1, "memory")
			for _, rec := range recs {
				if rec.Blueprint != BlueprintUnattributed || rec.Metric == MetricActive {
					t.Fatalf("a refused run produced %+v", rec)
				}
			}
			if got := testutil.ToFloat64(m.sbxRefused.WithLabelValues(c.reason)); got != 1 {
				t.Fatalf("refusal metric{reason=%s} = %v, want 1 (once per namespace, not per tick)", c.reason, got)
			}
			if n := testutil.CollectAndCount(m.sbxRefused); n != 1 {
				t.Fatalf("%d refusal series, want only reason=%s", n, c.reason)
			}
			if len(logs) != 1 || !strings.Contains(logs[0], c.reason) || !strings.Contains(logs[0], "bp-sbx-r1") {
				t.Fatalf("want one log line naming the namespace and %s, got %v", c.reason, logs)
			}
		})
	}
}

// The planted control: the same namespace, pod and quantities; only the annotation differs. The
// records must differ, or the attribution is unconditional.
func TestSandboxMismatchDiffersFromMatch(t *testing.T) {
	match, _, _ := runSandbox(t, sbxRun(approved), sbxRecords())
	mismatch, _, _ := runSandbox(t, sbxRun(other), sbxRecords())
	if find(match, "bp-sbx-r1/bpx", MetricCPU) == nil || find(mismatch, "bp-sbx-r1/bpx", MetricCPU) != nil {
		t.Fatal("attribution does not depend on the digest")
	}
	a, b := find(match, "bp-sbx-r1/bpx", MetricCPU), find(mismatch, "bp-sbx-r1/_unattributed", MetricCPU)
	if a.Blueprint == b.Blueprint || a.RecordID == b.RecordID {
		t.Fatalf("match and mismatch produced the same record: %+v %+v", a, b)
	}
	if len(match) == len(mismatch) {
		t.Fatalf("a refused run keeps the blueprint fee metric: %d vs %d records", len(match), len(mismatch))
	}
}

func TestSandboxApprovalChangeIsReadAtOnce(t *testing.T) {
	// The record is read uncached on every sample: when approved.digest moves, the next tick sees it.
	p := ctrPod("bp-sbx-r1", "probe", false, t0.Add(-time.Hour), time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dZ)})
	fc := &fakeCluster{pods: []corev1.Pod{p}, index: baseIndex(), records: sbxRecords(),
		runs: map[string]SandboxRun{"bp-sbx-r1": sbxRun(other)}}
	sink := &fakeSink{}
	var clock time.Time
	r := newRunner(fc, sink, &clock)
	drive(r, &clock, t0.Add(10*time.Second), t0.Add(2*time.Minute))
	fc.records = map[string]blueprintindex.Record{"bpx": {Approved: other, Metering: blueprintindex.ModeHost, Valid: true}}
	drive(r, &clock, t0.Add(2*time.Minute+30*time.Second), t0.Add(5*time.Minute+40*time.Second))
	if find(sink.all(), "bp-sbx-r1/bpx", MetricCPU) == nil {
		t.Fatalf("the run was not attributed once its digest became the approved one: %+v", sink.all())
	}
}

func TestSandboxAdapterBlueprintIsSkippedOnMatchOnly(t *testing.T) {
	run := SandboxRun{Tenant: "sandbox-test", Blueprint: "openstack", Digest: approved}
	recs, _, _ := runSandbox(t, run, sbxRecords())
	if len(recs) != 0 {
		t.Fatalf("an adapter-metered blueprint's run was metered: %+v", recs)
	}
	run.Digest = other
	recs, _, _ = runSandbox(t, run, sbxRecords())
	if find(recs, "bp-sbx-r1/_unattributed", MetricCPU) == nil {
		t.Fatal("a mismatching run of an adapter blueprint must still be billed")
	}
}

func TestSandboxPVCFollowsTheNamespace(t *testing.T) {
	pvc := func(ns string) []corev1.PersistentVolumeClaim {
		return []corev1.PersistentVolumeClaim{{
			Status: corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound,
				Capacity: corev1.ResourceList{corev1.ResourceStorage: *resourceQty("2Gi")}}}}
	}
	for digest, want := range map[string]string{approved: "bp-sbx-r1/bpx/default", other: "bp-sbx-r1/_unattributed/default"} {
		claims := pvc("bp-sbx-r1")
		claims[0].Namespace, claims[0].Name = "bp-sbx-r1", "data"
		fc := &fakeCluster{pods: nil, pvcs: claims, index: baseIndex(), records: sbxRecords(),
			runs: map[string]SandboxRun{"bp-sbx-r1": sbxRun(digest)}}
		sink := &fakeSink{}
		var clock time.Time
		r := newRunner(fc, sink, &clock)
		drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
		near(t, find(sink.all(), want, MetricPVC).Quantity, 2, "pvc "+want)
	}
}

func TestNonSandboxNamespaceUnchanged(t *testing.T) {
	// A tenant namespace is metered by the image join exactly as before, whatever runs exist
	// elsewhere, and a run namespace never takes the place of a tenant namespace.
	start := t0.Add(-time.Hour)
	pods := []corev1.Pod{
		ctrPod("t-alice", "px", true, start, time.Time{}, "500m", "1Gi", [2]string{"c", imgID(dX)}),
		ctrPod("t-alice", "pu", true, start, time.Time{}, "100m", "128Mi", [2]string{"c", imgID(dZ)}),
	}
	run := func(extra bool) []showback.UsageRecord {
		fc := &fakeCluster{tenants: map[string]string{"t-alice": "alice"}, pods: pods, index: baseIndex()}
		if extra {
			fc.runs = map[string]SandboxRun{"t-alice": sbxRun(other), "bp-sbx-r9": sbxRun(other)}
			fc.records = sbxRecords()
		}
		sink := &fakeSink{}
		var clock time.Time
		r := newRunner(fc, sink, &clock)
		drive(r, &clock, t0.Add(10*time.Second), t0.Add(5*time.Minute+40*time.Second))
		var out []showback.UsageRecord
		for _, rec := range sink.all() {
			if rec.Tenant == "alice" {
				out = append(out, rec)
			}
		}
		return out
	}
	without, with := run(false), run(true)
	if len(without) == 0 || len(without) != len(with) {
		t.Fatalf("tenant records changed: %d vs %d", len(without), len(with))
	}
	for i := range without {
		if without[i].RecordID != with[i].RecordID || without[i].Quantity != with[i].Quantity {
			t.Fatalf("tenant record %d changed: %+v vs %+v", i, without[i], with[i])
		}
	}
	near(t, find(without, "t-alice/bpx", MetricCPU).Quantity, 0.5, "bpx")
}

func TestSandboxRefusalLoggedAgainAfterNamespaceRecreated(t *testing.T) {
	fc := &fakeCluster{index: baseIndex(), records: sbxRecords(), runs: map[string]SandboxRun{"bp-sbx-r1": sbxRun(other)}}
	var logs []string
	r := newRunner(fc, &fakeSink{}, new(time.Time))
	r.Log = funcr.New(func(_, args string) { logs = append(logs, args) }, funcr.Options{})
	r.Metrics = NewMetrics(nil)
	for i := 0; i < 3; i++ {
		r.resolveSandboxes(fc.runs, fc.records)
	}
	if len(logs) != 1 {
		t.Fatalf("logged %d times over 3 scrapes", len(logs))
	}
	r.resolveSandboxes(nil, nil) // namespace gone: forgotten
	r.resolveSandboxes(fc.runs, fc.records)
	if len(logs) != 2 {
		t.Fatalf("a new namespace of the same name is a new refusal: %d logs", len(logs))
	}
}

func resourceQty(s string) *resource.Quantity { q := resource.MustParse(s); return &q }
