package childreader

import (
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func sampleEnv(t *testing.T, on bool) *env {
	e := newEnv(t)
	if on {
		e.r.Cfg.SampleWindow = time.Minute
	}
	api := e.addChild("uid-1", "alice")
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}}
	api.comps = append(api.comps, composition("WebApp", "shop", "comp-shop", "v1-0-0"))
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{
		pod("apps", "shop-a", map[string]string{CompositionIDLabel: "comp-shop"}, "500m", "1Gi", old),
		pod("apps", "shop-b", map[string]string{CompositionIDLabel: "comp-shop"}, "500m", "1Gi", old),
		pod("apps", "loose", nil, "100m", "256Mi", old), // no composition: in the total only
	}
	return e
}

func (e *env) sampleLines() []string {
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	var out []string
	for _, s := range e.sink.samples {
		out = append(out, fmt.Sprintf("%s %s/%s/%s %s=%.3f %s", s.Minute.Format("15:04"), s.Feed, s.Tenant, s.CompositionID, s.Metric, s.Quantity, s.Unit))
	}
	sort.Strings(out)
	return out
}

// A whole minute posts the tenant's total (every pod the child listed) and each composition's sum, in the metric's unit, at the minute
// it covers; usage no composition owns is in the total only; and the first minute, covered only from the first sample, is partial: it is
// not written and it is counted, never filled in.
func TestSamplesPostWholeMinutes(t *testing.T) {
	e := sampleEnv(t, true)
	runWindow(e) // polls at 10:00:30 .. 10:06:30
	lines := e.sampleLines()
	for _, want := range []string{
		"10:00 compute/alice/ compute.cpu=1.100 core",
		"10:00 compute/alice/ compute.memory=2.250 GiB",
		"10:00 compute/alice/comp-shop compute.cpu=1.000 core",
		"10:00 compute/alice/comp-shop compute.memory=2.000 GiB",
	} {
		if !contains(lines, want) {
			t.Errorf("missing %q in\n%s", want, strings.Join(lines, "\n"))
		}
	}
	for _, l := range lines {
		if strings.Contains(l, "/_unattributed") || strings.Contains(l, "selfservice-krateo") {
			t.Errorf("a composition-less bucket became a composition row: %s", l)
		}
		if strings.HasPrefix(l, "09:59") {
			t.Errorf("the partial first minute was written: %s", l)
		}
	}
	// minutes 10:00 .. 10:05 close with the polls up to 10:06:30 (grace 30s): a row per minute, no gaps, no duplicates
	seen := map[string]int{}
	for _, l := range lines {
		if strings.Contains(l, "compute/alice/ compute.cpu") {
			seen[l[:5]]++
		}
	}
	for _, m := range []string{"10:00", "10:01", "10:02", "10:03", "10:04", "10:05"} {
		if seen[m] != 1 {
			t.Errorf("minute %s: %d total rows, want 1 (%v)", m, seen[m], seen)
		}
	}
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	for _, s := range e.sink.samples {
		if s.Source != "host-meter" || s.Minute.Second() != 0 {
			t.Errorf("source/alignment: %+v", s)
		}
	}
}

// Billing is untouched: with samples on or off, the usage and observed rows are the same ones, byte for byte.
func TestSamplesLeaveBillingUnchanged(t *testing.T) {
	render := func(on bool) string {
		e := sampleEnv(t, on)
		runWindow(e)
		e.sink.mu.Lock()
		defer e.sink.mu.Unlock()
		var out []string
		for _, u := range e.sink.usage {
			out = append(out, fmt.Sprintf("U %s %s %s %s %g %s-%s", u.RecordID, u.CompositionID, u.Metric, u.Unit, u.Quantity, u.WindowStart.Format("15:04"), u.WindowEnd.Format("15:04")))
		}
		for _, o := range e.sink.observed {
			out = append(out, fmt.Sprintf("O %s %s %g %s", o.Feed, o.Metric, o.Quantity, o.WindowStart.Format("15:04")))
		}
		sort.Strings(out)
		return strings.Join(out, "\n")
	}
	off, on := render(false), render(true)
	if off == "" {
		t.Fatal("the control posted no billing rows at all")
	}
	if off != on {
		t.Fatalf("billing rows differ with samples on:\n--- off\n%s\n--- on\n%s", off, on)
	}
}

func TestSamplesOffPostsNone(t *testing.T) {
	e := sampleEnv(t, false)
	runWindow(e)
	if n := len(e.sink.samples); n != 0 {
		t.Fatalf("%d samples with SampleWindow 0", n)
	}
}

// A showback that is briefly unreachable keeps the minutes for the next poll; the same minute is then posted once. A refusal is not retried.
func TestSamplesRetryAndRefusal(t *testing.T) {
	e := sampleEnv(t, true)
	e.sink.failSamples = errors.New("showback unreachable")
	runWindow(e)
	if len(e.sink.samples) != 0 {
		t.Fatal("posted despite the failure")
	}
	e.sink.failSamples = nil
	e.minute()
	lines := e.sampleLines()
	if !contains(lines, "10:00 compute/alice/ compute.cpu=1.100 core") {
		t.Fatalf("the held minute was lost instead of retried:\n%s", strings.Join(lines, "\n"))
	}
	n := 0
	for _, l := range lines {
		if strings.HasPrefix(l, "10:00 compute/alice/ compute.cpu") {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("minute 10:00 posted %d times", n)
	}

	r := sampleEnv(t, true)
	r.sink.failSamples = &showback.PermanentError{Status: 400, Body: "bad row"}
	runWindow(r)
	r.sink.failSamples = nil
	r.minute()
	for _, l := range r.sampleLines() {
		if strings.HasPrefix(l, "10:00") {
			t.Fatalf("a refused minute was retried: %s", l)
		}
	}
}

func contains(l []string, s string) bool {
	for _, x := range l {
		if x == s {
			return true
		}
	}
	return false
}

// Every usage record a holder posts carries the lease epoch of its tenure (and nothing else about the records changes); without a Lease
// there is no epoch and the records are what they always were.
func TestUsageRecordsCarryTheLeaseEpoch(t *testing.T) {
	post := func(tn *showback.Tenure) []showback.UsageRecord {
		e := sampleEnv(t, false)
		e.r.Cfg.Tenure = tn
		runWindow(e)
		e.sink.mu.Lock()
		defer e.sink.mu.Unlock()
		return append([]showback.UsageRecord(nil), e.sink.usage...)
	}
	with, without := post(&showback.Tenure{Lease: "ns/child-reader", LeaseAt: 1780000000, Epoch: 0}), post(nil)
	if len(with) == 0 || len(with) != len(without) {
		t.Fatalf("records: %d with an epoch, %d without", len(with), len(without))
	}
	for i := range with {
		if with[i].PieceEpoch == nil || *with[i].PieceEpoch != 0 {
			t.Errorf("record %d has no epoch 0: %+v", i, with[i].PieceEpoch)
		}
		if with[i].PieceLease != "ns/child-reader" || with[i].PieceLeaseAt == nil || *with[i].PieceLeaseAt != 1780000000 {
			t.Errorf("record %d does not name its Lease and its creation: %q %v", i, with[i].PieceLease, with[i].PieceLeaseAt)
		}
		if without[i].PieceEpoch != nil || without[i].PieceLease != "" || without[i].PieceLeaseAt != nil {
			t.Errorf("record %d carries an epoch without a Lease", i)
		}
		a, b := with[i], without[i]
		a.PieceEpoch, a.PieceLease, a.PieceLeaseAt = nil, "", nil
		if a.RecordID != b.RecordID || a.Quantity != b.Quantity {
			t.Errorf("the epoch changed the record: %+v vs %+v", a, b)
		}
	}
}
