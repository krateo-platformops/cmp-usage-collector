package collector_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// unsigned takes the turn out of what is stored, as a release does that writes the stored windows but does not know it.
func (x *rrig) unsigned(t *testing.T) {
	t.Helper()
	s := &store.SecretStore{Reader: x.host, Writer: x.host, Namespace: "cmp-usage-readers"}
	k := store.Key{HostNamespace: "alice", VCluster: "acme", InstallNamespace: "openstack"}
	m := map[string]json.RawMessage{}
	if err := json.Unmarshal([]byte(x.windows(t)), &m); err != nil {
		t.Fatal(err)
	}
	if m["turn"] == nil || m["seen"] == nil {
		t.Fatalf("control: what is stored has no turn or no measurement: %v", m)
	}
	delete(m, "turn")
	b, _ := json.Marshal(m)
	_, rev, err := s.LoadWindows(context.Background(), k)
	if err == nil {
		_, err = s.SaveWindows(context.Background(), k, collector.EncodeForTest(string(b)), rev)
	}
	if err != nil {
		t.Fatal(err)
	}
}

// TestWhatAnotherReleaseMeasuredIsNotFilled: 10:00 is measured here, 10:05 to 10:15 by an earlier release, which leaves the stored windows
// alone, and 10:20 here again. A volume is deleted meanwhile, so a window filled afterwards would be lower than the one that was measured.
func TestWhatAnotherReleaseMeasuredIsNotFilled(t *testing.T) {
	for _, tc := range []struct {
		name   string
		before func(x *rrig) // at the start of 10:05
		after  func(t *testing.T, x *rrig)
	}{
		{"it held the Lease", func(x *rrig) { x.turns++ }, nil},
		{"the process before it still writes", func(x *rrig) { x.turns++; x.tick() }, nil},
		{"the Lease was made anew", nil, func(_ *testing.T, x *rrig) { x.lease = "another" }},
		{"the stored windows do not say whose they are", nil, func(t *testing.T, x *rrig) { x.unsigned(t) }},
		{"there is no leader election", nil, nil},
	} {
		for _, on := range []bool{false, true} {
			if on && strings.Contains(tc.name, "still writes") {
				continue // with a record per resource the window of a change of release is a matter of its own (docs/usage.md)
			}
			x := newRR(t, on)
			if strings.Contains(tc.name, "no leader election") {
				x.noLease, x.col.Turn = true, nil
			}
			x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
			x.tick() // 10:00
			for i := 0; i < 3; i++ {
				x.nextWindow()
				if i == 0 && tc.before != nil {
					tc.before(x)
				}
				if i == 2 {
					x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.StorageGiB, p.Volumes = 30, p.Volumes[:1] })
				}
				x.earlierRelease(t)
			}
			if tc.after != nil {
				tc.after(t, x)
			}
			x.restart()
			for i := 0; i < 2; i++ {
				x.nextWindow()
				x.tick() // 10:20, 10:25
			}
			if got := x.figures("storage.used"); got != "40 40 40 30 30" {
				t.Errorf("%s, per resource %v: storage %s", tc.name, on, got)
			}
			if got := x.figures("vcpu.used"); got != "7 7 7 7 7" {
				t.Errorf("%s, per resource %v: vCPU %s", tc.name, on, got)
			}
			if st := x.state("alice"); st.WindowsFilled+st.WindowsOpen+st.WindowsNotRecorded != 0 {
				t.Errorf("%s, per resource %v: %+v", tc.name, on, st)
			}
			want := 3 * 2 * 3.0 // windows, projects, services
			if strings.Contains(tc.name, "still writes") {
				want = 2 * 2 * 3
			}
			if got := testutil.ToFloat64(x.col.Metrics.Filled.WithLabelValues("alice", "alice", "acme", "unknown")); got != want {
				t.Errorf("%s, per resource %v: %v windows counted as unknown, want %v", tc.name, on, got, want)
			}
			if !strings.Contains(x.logs.String(), "are not filled") {
				t.Errorf("%s, per resource %v: the log does not say so", tc.name, on)
			}
		}
	}
}

// TestEveryProcessOfAnOutageTakesItsTurn: one process after the other starts and ends while OpenStack does not answer. None measures
// anything, and the gap is filled all the same.
func TestEveryProcessOfAnOutageTakesItsTurn(t *testing.T) {
	for _, on := range []bool{false, true} {
		x := newRR(t, on)
		x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
		x.tick()
		x.alice.SetFail("/keystone", http.StatusServiceUnavailable)
		for i := 0; i < 3; i++ {
			x.nextWindow()
			x.restart()
			x.tick()
		}
		x.alice.SetFail("/keystone", 0)
		x.nextWindow()
		x.tick()
		if got := x.figures("vcpu.used"); got != "7 7c 7c 7c 7" {
			t.Errorf("per resource %v: vCPU %s", on, got)
		}
		if got := x.figures("storage.used"); got != "40 40m 40m 40m 40" {
			t.Errorf("per resource %v: storage %s", on, got)
		}
		if got := testutil.ToFloat64(x.col.Metrics.Filled.WithLabelValues("alice", "alice", "acme", "unknown")); got != 0 {
			t.Errorf("per resource %v: %v windows counted as unknown", on, got)
		}
	}
}

// TestATurnThatCannotBeReadDecidesNothing: until the Lease can be read, nothing is filled and nothing forgotten. A window that was not
// sent in that time is filled afterwards, or counted as unknown if somebody was there in between.
func TestATurnThatCannotBeReadDecidesNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		on   bool
		more int64 // holders in between
		want string
		left float64 // windows counted as unknown: 10:05 and 10:10 of two projects and three services
	}{
		{"the process right after", false, 0, "7 7c 7 7 -", 0}, {"somebody in between", false, 1, "7 - 7 7 -", 12},
		{"per resource, the process right after", true, 0, "7 7c 7c 7 -", 0}, {"per resource, somebody in between", true, 1, "7 - - 7 -", 12},
	} {
		x := newRR(t, tc.on)
		x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
		x.tick() // 10:00
		x.turns += tc.more
		x.restart()
		turn, down := x.col.Turn, true
		x.col.Turn = func(ctx context.Context) (collector.Turn, error) {
			if down {
				return collector.Turn{}, errors.New("no answer")
			}
			return turn(ctx)
		}
		x.nextWindow()
		x.tick() // 10:05: the first window of a process that does not know what was sent before is not sent
		x.nextWindow()
		x.tick() // 10:10: sent, unless every resource has a record (what was sent before must be known then)
		if stored := x.windows(t); !strings.Contains(stored, `"turn":{"lease":"lease","n":0}`) {
			t.Errorf("%s: written without knowing the turn: %s", tc.name, stored)
		}
		down = false
		x.nextWindow()
		x.tick() // 10:15
		if got := x.figures("vcpu.used"); got != tc.want {
			t.Errorf("%s: vCPU %s, want %s", tc.name, got, tc.want)
		}
		if got := testutil.ToFloat64(x.col.Metrics.Filled.WithLabelValues("alice", "alice", "acme", "unknown")); got != tc.left {
			t.Errorf("%s: %v windows counted as unknown, want %v", tc.name, got, tc.left)
		}
	}
}

// TestWhatWaitsToBeSentIsNobodysTurn: a window that was measured and not sent yet is sent, whoever was there in between.
func TestWhatWaitsToBeSentIsNobodysTurn(t *testing.T) {
	x := newRR(t, false)
	x.sb.down = true
	x.tick() // 10:00
	x.turns++
	x.restart()
	x.sb.down = false
	x.nextWindow()
	x.nextWindow()
	x.tick() // 10:10
	x.mustSum(t, "10:00", "10:10")
}

func TestLeaseTurn(t *testing.T) {
	holder, n := "pod-a_1234", int32(4)
	lease := func(change func(*coordinationv1.Lease)) *coordinationv1.Lease {
		l := &coordinationv1.Lease{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "lease", UID: "u-1"}, Spec: coordinationv1.LeaseSpec{HolderIdentity: &holder, LeaseTransitions: &n}}
		change(l)
		return l
	}
	other := "pod-ab_1234"
	for _, tc := range []struct {
		name   string
		change func(*coordinationv1.Lease)
		ok     bool
	}{
		{"held by this pod", func(*coordinationv1.Lease) {}, true},
		{"held by another", func(l *coordinationv1.Lease) { l.Spec.HolderIdentity = &other }, false},
		{"held by nobody", func(l *coordinationv1.Lease) { l.Spec.HolderIdentity = nil }, false},
		{"no count", func(l *coordinationv1.Lease) { l.Spec.LeaseTransitions = nil }, false},
		{"another name", func(l *coordinationv1.Lease) { l.Name = "x" }, false},
	} {
		got, err := collector.LeaseTurn(fake.NewClientBuilder().WithObjects(lease(tc.change)).Build(), "ns", "lease", "pod-a")(context.Background())
		if tc.ok != (err == nil) || (tc.ok && got != collector.Turn{Lease: "u-1", N: 4}) {
			t.Errorf("%s: %+v %v", tc.name, got, err)
		}
	}
}
