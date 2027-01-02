package collector_test

import (
	"fmt"
	"net/http"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
)

// The OpenStack of these tests stops answering at 10:02 and answers again at 10:21, so the windows 10:05, 10:10 and 10:15 have no
// measurement. What happened meanwhile is told by the change a test makes.

// fullProject has totals its servers and volumes explain: 3 servers with 7 vCPU and 7168 MiB, 40 GiB, 2 floating IPs.
func fullProject() openstacktest.Project {
	p := webProject()
	p.StorageGiB = 40
	return p
}

// cut takes OpenStack away over three windows, makes change meanwhile and lets it answer again.
func (x *rrig) cut(t *testing.T, restart bool, change func(p *openstacktest.Project)) {
	t.Helper()
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
	x.tick() // 10:00, read at 10:01
	x.alice.SetFail("/keystone", http.StatusServiceUnavailable)
	for i := 0; i < 3; i++ {
		x.nextWindow()
		if restart && i == 1 {
			x.restart()
		}
		x.tick()
	}
	if got := x.windowsWith("p-web", "vcpu.used"); got != "10:00" {
		t.Fatalf("control: windows while it does not answer: %s", got)
	}
	x.alice.SetFail("/keystone", 0)
	if change != nil {
		x.alice.SetProject("p-web", change)
	}
	x.nextWindow()
	x.tick() // 10:20, read at 10:21
}

// windowsWith are the windows a resource has a row of a metric in.
func (x *rrig) windowsWith(id, metric string) string {
	var out []string
	for m := 0; m < 60; m += 5 {
		if w := fmt.Sprintf("10:%02d", m); x.row(id, metric, w) != nil {
			out = append(out, w)
		}
	}
	return strings.Join(out, " ")
}

// figures are a metric of the web project over the windows 10:00 to 10:20, and how each was filled ("" measured, c complete, m minimum).
func (x *rrig) figures(metric string) string {
	var out []string
	sums := x.sums()
	for m := 0; m <= 20; m += 5 {
		w := fmt.Sprintf("10:%02d", m)
		v, ok := sums["web "+metric+" "+w]
		if !ok {
			out = append(out, "-")
			continue
		}
		how := map[string]bool{}
		for _, r := range x.sb.records("alice") {
			if r.Metric == metric && r.WindowStart.Format("15:04") == w && r.Tags[collector.TagProject] == "web" {
				how[r.Tags[collector.TagFilled]] = true
			}
		}
		if len(how) != 1 {
			out = append(out, fmt.Sprintf("%v mixed %v", v, how))
			continue
		}
		for h := range how {
			out = append(out, fmt.Sprintf("%v%.1s", v, h))
		}
	}
	return strings.Join(out, " ")
}

func TestPastWindowsAreFilled(t *testing.T) {
	type want struct{ cpu, servers, storage, ips string }
	same := want{"7 7c 7c 7c 7", "3 3c 3c 3c 3", "40 40m 40m 40m 40", "2 2m 2m 2m 2"}
	with := func(w want, change func(*want)) want { change(&w); return w }
	for _, tc := range []struct {
		name   string
		change func(p *openstacktest.Project)
		want   want
	}{
		{"nothing changed", nil, same},
		{"a server was created and deleted", func(p *openstacktest.Project) {
			p.Servers = append(p.Servers, openstacktest.Server{ID: "srv-short", VCPUs: 8, RAM: 1024, Created: "2026-11-01T10:07:00Z", Updated: "2026-11-01T10:13:00Z",
				Deleted: true, Terminated: "2026-11-01T10:13:00.000000", Actions: []openstacktest.Action{{Name: "create", Start: "2026-11-01T10:07:00.000000"}, {Name: "delete", Start: "2026-11-01T10:12:58.000000"}}})
		}, with(same, func(w *want) { w.cpu, w.servers = "7 7c 15c 7c 7", "3 3c 4c 3c 3" })},
		{"a server that never ran was deleted", func(p *openstacktest.Project) {
			p.Servers = append(p.Servers, openstacktest.Server{ID: "srv-err", VCPUs: 8, RAM: 1024, Created: "2026-11-01T10:04:00Z", Updated: "2026-11-01T10:12:00Z",
				Deleted: true, Actions: []openstacktest.Action{{Name: "create", Start: "2026-11-01T10:04:00.000000"}, {Name: "delete", Start: "2026-11-01T10:12:00.000000"}}})
		}, with(same, func(w *want) { w.cpu, w.servers = "7 15c 15c 7c 7", "3 4c 4c 3c 3" })},
		{"a server was deleted", func(p *openstacktest.Project) {
			p.Instances, p.Cores, p.RAMMiB = 2, 3, 3072
			s := &p.Servers[2]
			s.Deleted, s.Terminated, s.Updated = true, "2026-11-01T10:08:00.000000", "2026-11-01T10:08:00Z"
		}, with(same, func(w *want) { w.cpu, w.servers = "7 7c 3c 3c 3", "3 3c 2c 2c 2" })},
		{"a server was resized", func(p *openstacktest.Project) {
			p.Cores = 11
			s := &p.Servers[2]
			s.VCPUs, s.Updated, s.Actions = 8, "2026-11-01T10:12:00Z", []openstacktest.Action{{Name: "resize", Start: "2026-11-01T10:11:00.000000"}, {Name: "confirmResize", Start: "2026-11-01T10:12:00.000000"}}
		}, with(same, func(w *want) { w.cpu, w.servers = "7 3m 3m 3m 11", "3 2m 2m 2m 3" })},
		{"a deleted server was purged, so the list does not explain the total before", func(p *openstacktest.Project) {
			p.Instances, p.Cores, p.RAMMiB, p.Servers = 2, 3, 3072, p.Servers[:2]
		}, with(same, func(w *want) { w.cpu, w.servers = "7 3m 3m 3m 3", "3 2m 2m 2m 2" })},
		{"a volume was deleted", func(p *openstacktest.Project) { p.StorageGiB, p.Volumes = 30, p.Volumes[:1] },
			with(same, func(w *want) { w.storage = "40 30m 30m 30m 30" })},
		{"a volume was enlarged", func(p *openstacktest.Project) {
			p.StorageGiB, p.Volumes[0].Size, p.Volumes[0].Updated = 120, 100, "2026-11-01T10:08:00.000000"
		}, with(same, func(w *want) { w.storage = "40 20m 120m 120m 120" })},
		{"a volume came from another project", func(p *openstacktest.Project) {
			p.StorageGiB = 540
			p.Volumes = append(p.Volumes, openstacktest.Volume{ID: "vol-moved", Size: 500, Updated: "2026-11-01T10:14:00.000000"})
		}, with(same, func(w *want) { w.storage = "40 40m 40m 540m 540" })},
		{"the total does not count snapshots", func(p *openstacktest.Project) { p.StorageGiB = 30 },
			with(same, func(w *want) { w.storage = "40 30m 30m 30m 30" })},
		{"a floating IP was created, another deleted", func(p *openstacktest.Project) {
			p.FloatingIPs = []openstacktest.FloatingIPItem{{ID: "fip-1"}, {ID: "fip-3", Created: "2026-11-01T10:09:00Z"}}
		}, with(same, func(w *want) { w.ips = "2 1m 2m 2m 2" })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, mode := range []struct{ on, restart bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
				x := newRR(t, mode.on)
				x.cut(t, mode.restart, tc.change)
				got := want{x.figures("vcpu.used"), x.figures("instances.count"), x.figures("storage.used"), x.figures("floating_ips.count")}
				if got != tc.want {
					t.Errorf("%+v\n got %+v\nwant %+v", mode, got, tc.want)
				}
				if st := x.state("alice"); st.WindowsOpen != 0 || st.WindowsFilled != 18 || st.WindowsNotRecorded != 0 { // 3 windows, 2 projects, 3 services
					t.Errorf("%+v: open %d filled %d not recorded %d", mode, st.WindowsOpen, st.WindowsFilled, st.WindowsNotRecorded)
				}
			}
		})
	}
}

// TestALateRecordTakesThePlaceOfAnEarlierOne: with the same id, and priced at its own window.
func TestALateRecordTakesThePlaceOfAnEarlierOne(t *testing.T) {
	x := newRR(t, false)
	x.cut(t, false, nil)
	r := x.row("p-web", "vcpu.used", "10:10")
	ws := time.Date(2026, 11, 1, 10, 10, 0, 0, time.UTC)
	if r == nil || !r.WindowEnd.Equal(ws.Add(5*time.Minute)) || r.CompositionID != aliceUID {
		t.Fatalf("%+v", r)
	}
	x.now = ws.Add(time.Minute)
	n := len(x.sb.records("alice"))
	x.earlierRelease(t) // what a window measured in time looks like
	if got := len(x.sb.records("alice")); got != n {
		t.Fatalf("the same window on time and late are %d records more", got-n)
	}
}

// TestFillingInterruptedCountsNothingTwice: the process ends, or the answer is lost, after the filled windows were stored; then volumes are
// gone, or the records per resource are switched over, and the gap is filled once more.
func TestFillingInterruptedCountsNothingTwice(t *testing.T) {
	for _, from := range []bool{true, false} {
		for _, to := range []bool{true, false} {
			x := newRR(t, from)
			x.cutUntilBack(t)
			x.sb.loseFrom = 6 // after the current window and four parts: the web project's storage is stored without an answer
			x.nextWindow()
			x.tick()
			if x.row("p-web", "storage.used", "10:15") == nil || x.state("alice").WindowsOpen == 0 {
				t.Fatalf("control %v: %+v", from, x.state("alice"))
			}
			x.sb.loseFrom = 0
			x.restart()
			x.set(to)
			x.alice.SetProject("p-web", func(p *openstacktest.Project) {
				p.StorageGiB, p.Volumes, p.Snapshots = 20, p.Volumes[:1], nil
			})
			x.nextWindow()
			x.tick()
			if got := x.figures("vcpu.used"); got != "7 7c 7c 7c 7" {
				t.Errorf("%v to %v: vCPU %s", from, to, got)
			}
			if got := x.figures("storage.used"); got != "40 20m 20m 20m 40" {
				t.Errorf("%v to %v: storage %s", from, to, got)
			}
		}
	}
}

// cutUntilBack is cut without the first answer after it.
func (x *rrig) cutUntilBack(t *testing.T) {
	t.Helper()
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
	x.tick()
	x.alice.SetFail("/keystone", http.StatusServiceUnavailable)
	for i := 0; i < 3; i++ {
		x.nextWindow()
		x.tick()
	}
	x.alice.SetFail("/keystone", 0)
}

// TestTheWindowSentJustBeforeTheEndIsNotCountedTwice: a process sent 10:05 resource by resource and was killed before it noted that.
func TestTheWindowSentJustBeforeTheEndIsNotCountedTwice(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
	x.tick()
	stored := x.col.Windows
	x.nextWindow()
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { // created in the window, before it was read
		p.StorageGiB = 90
		p.Volumes = append(p.Volumes, openstacktest.Volume{ID: "vol-new", Size: 50, Created: "2026-11-01T10:05:30.000000"})
	})
	x.col.Windows = &downAfterLoad{Windows: stored}
	x.tick()
	if x.row("vol-new", "storage.used", "10:05") == nil {
		t.Fatal("control: the window was not sent")
	}
	x.restart()
	x.col.Windows = stored
	x.nextWindow()
	x.nextWindow()
	x.tick() // 10:15
	if got := x.total("storage.used", "10:05"); got != 40 {
		t.Errorf("10:05 has %v GiB, want the 40 of its start", got)
	}
	if got := x.total("storage.used", "10:10"); got != 90 {
		t.Errorf("10:10 has %v GiB, want 90", got)
	}
}

func TestWhatCannotBeProvenStaysMissingAndIsSaid(t *testing.T) {
	t.Run("the project is gone", func(t *testing.T) {
		x := newRR(t, false)
		x.cutUntilBack(t)
		x.alice.Projects = x.alice.Projects[:1]
		x.nextWindow()
		x.tick()
		if got := x.windowsWith("p-web", "vcpu.used"); got != "10:00 10:20" || x.row("p-web", "vcpu.used", "10:20").Tags[collector.TagEnded] != "true" {
			t.Errorf("windows of a deleted project, the last one saying that it is gone: %s", got)
		}
		if st := x.state("alice"); st.WindowsNotRecorded != 9 || st.WindowsOpen != 0 {
			t.Errorf("%+v", st)
		}
		if !strings.Contains(x.logs.String(), "cmp.usage.window_gap how=final") || !strings.Contains(strings.Join(x.reasons(), ","), "UsageGap") {
			t.Error("not said in the log or not on the instance")
		}
	})
	t.Run("older than the limit", func(t *testing.T) {
		x := newRR(t, false)
		x.col.Cfg.FillMaxAge = 10 * time.Minute // at 10:20 that is from 10:10 on
		x.cut(t, false, nil)
		if got := x.figures("vcpu.used"); got != "7 - 7c 7c 7" {
			t.Errorf("vCPU %s", got)
		}
		if st := x.state("alice"); st.WindowsNotRecorded != 6 || st.WindowsFilled != 12 {
			t.Errorf("%+v", st)
		}
	})
	t.Run("switched off", func(t *testing.T) {
		x := newRR(t, false)
		x.col.Cfg.FillMaxAge = 0
		x.cut(t, false, nil)
		if got := x.figures("vcpu.used"); got != "7 - - - 7" {
			t.Errorf("vCPU %s", got)
		}
	})
	t.Run("the past cannot be read yet", func(t *testing.T) {
		x := newRR(t, false)
		x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
		x.cut(t, false, nil)
		if got := x.figures("vcpu.used"); got != "7 - - - 7" {
			t.Errorf("vCPU %s", got)
		}
		if got := x.figures("storage.used"); got != "40 40m 40m 40m 40" {
			t.Errorf("storage %s", got)
		}
		if st := x.state("alice"); st.WindowsOpen != 3 || st.WindowsNotRecorded != 0 {
			t.Errorf("%+v", st)
		}
		x.alice.SetFail("/nova/v2.1/servers", 0)
		x.restart()
		x.nextWindow()
		x.tick()
		if got := x.figures("vcpu.used"); got != "7 7c 7c 7c 7" {
			t.Errorf("afterwards: vCPU %s", got)
		}
	})
}

// TestAMissedServiceIsFilledAlone: compute was measured in every window and must not be touched.
func TestAMissedServiceIsFilledAlone(t *testing.T) {
	x := newRR(t, false)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
	x.tick()
	x.alice.SetFail("/cinder", http.StatusServiceUnavailable)
	for i := 0; i < 3; i++ {
		x.nextWindow()
		x.tick()
	}
	x.alice.SetFail("/cinder", 0)
	x.nextWindow()
	x.tick()
	if got := x.figures("vcpu.used"); got != "7 7 7 7 7" {
		t.Errorf("vCPU %s", got)
	}
	if got := x.figures("storage.used"); got != "40 40m 40m 40m 40" {
		t.Errorf("storage %s", got)
	}
}

// TestNothingIsFilledBeforeTheFirstMeasurement: a new installation, and one whose collector is updated to this version, have no gap.
func TestNothingIsFilledBeforeTheFirstMeasurement(t *testing.T) {
	x := newRR(t, false)
	x.alice.SetFail("/keystone", http.StatusServiceUnavailable)
	x.tick()
	x.nextWindow()
	x.tick()
	x.alice.SetFail("/keystone", 0)
	x.nextWindow()
	x.tick()
	if got := x.windowsWith("p-web", "vcpu.used"); got != "10:10" {
		t.Errorf("windows %s", got)
	}
	if st := x.state("alice"); st.WindowsFilled+st.WindowsNotRecorded+st.WindowsOpen != 0 {
		t.Errorf("%+v", st)
	}
}

// TestALongGapIsFilledInParts: no attempt sends more than a bounded number of records, and each part is noted.
func TestALongGapIsFilledInParts(t *testing.T) {
	x := newRR(t, false)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
	x.tick()
	x.col.Cfg.FillMaxAge = 15 * 24 * time.Hour
	x.now = x.now.Add(14 * 24 * time.Hour) // about 40,000 records, twice what one attempt sends
	most := 0
	for i := 0; i < 5; i++ {
		before := x.sb.count()
		x.tick()
		most = max(most, x.sb.count()-before)
		x.restart()
		x.nextWindow()
	}
	if most > 21000 || most < 5000 {
		t.Errorf("most records of one attempt: %d", most)
	}
	n := map[int64]bool{}
	for _, r := range x.sb.records("alice") {
		if r.ResourceID == "p-web" && r.Metric == "vcpu.used" {
			if r.Quantity != 7 {
				t.Fatalf("%+v", r)
			}
			n[r.WindowStart.Unix()] = true
		}
	}
	if len(n) != 14*288+5 {
		t.Errorf("%d windows, want %d", len(n), 14*288+5)
	}
	if st := x.state("alice"); st.WindowsOpen != 0 {
		t.Errorf("%+v", st)
	}
}

// TestPurgedServersMakeNoCompleteWindow: two days without a figure, in which a server lived that OpenStack has purged since. Nothing shows
// it, so the windows are complete only if nothing is purged that early.
func TestPurgedServersMakeNoCompleteWindow(t *testing.T) {
	for kept, want := range map[time.Duration]string{24 * time.Hour: collector.FilledMinimum, 72 * time.Hour: collector.FilledComplete, 0: collector.FilledComplete} {
		x := newRR(t, false)
		x.col.Cfg.DeletedServersKept = kept
		x.alice.SetProject("p-web", func(p *openstacktest.Project) { *p = fullProject() })
		x.tick()
		x.now = x.now.Add(48 * time.Hour)
		x.tick()
		if r := x.row("p-web", "vcpu.used", "10:10"); r == nil || r.Quantity != 7 || r.Tags[collector.TagFilled] != want {
			t.Errorf("deleted servers kept for %s: %+v, want %s", kept, r, want)
		}
	}
}

// TestTheEndOfAProjectIsSaidOnce: a project that is gone gets one last record that says so, with a zero, in the first window without it.
// One that only cannot be read gets none, also when OpenStack does not answer at all.
func TestTheEndOfAProjectIsSaidOnce(t *testing.T) {
	ended := func(x *rrig) string {
		var out []string
		for _, r := range x.sb.records("alice") {
			if r.Tags[collector.TagEnded] != "" {
				if r.Quantity != 0 || r.Tags[collector.TagProjectRow] != "true" {
					t.Errorf("%+v", r)
				}
				out = append(out, r.ResourceID+" "+r.Metric+" "+r.WindowStart.Format("15:04"))
			}
		}
		sort.Strings(out)
		return strings.Join(out, ", ")
	}
	for _, on := range []bool{false, true} {
		x := newRR(t, on)
		x.tick()
		x.alice.SetFail("/cinder", http.StatusServiceUnavailable)
		x.nextWindow()
		x.tick()
		x.alice.SetFail("/keystone", http.StatusServiceUnavailable)
		x.nextWindow()
		x.tick()
		if got := ended(x); got != "" {
			t.Errorf("%v: an outage was taken for the end: %s", on, got)
		}
		x.alice.SetFail("/cinder", 0)
		x.alice.SetFail("/keystone", 0)
		x.nextWindow()
		x.tick() // 10:15, all there
		web := x.alice.Projects[1]
		x.alice.Projects = x.alice.Projects[:1]
		x.nextWindow()
		x.sb.down = true
		x.tick() // 10:20, gone, and showback does not take it
		x.restart()
		x.sb.down = false
		x.nextWindow()
		x.tick()
		x.nextWindow()
		x.tick()
		if got, want := ended(x), "p-web floating_ips.count 10:20, p-web instances.count 10:20, p-web ram.used 10:20, p-web storage.used 10:20, p-web vcpu.used 10:20"; got != want {
			t.Errorf("%v: %s\nwant %s", on, got, want)
		}
		x.alice.Projects = append(x.alice.Projects, web)
		x.nextWindow()
		x.tick()
		if r := x.row("p-web", "vcpu.used", "10:35"); r == nil || r.Tags[collector.TagEnded] != "" {
			t.Errorf("%v: back again: %+v", on, r)
		}
	}
}

// TestEveryMeasuredPartHasTheProjectsOwnRow: what is not there was not measured.
func TestEveryMeasuredPartHasTheProjectsOwnRow(t *testing.T) {
	for _, on := range []bool{false, true} {
		x := newRR(t, on)
		x.cut(t, false, nil)
		n := map[string]int{}
		for _, r := range x.sb.records("alice") {
			own := r.ResourceID == "p-web" || r.ResourceID == "a-admin"
			if own != (r.Tags[collector.TagProjectRow] == "true") {
				t.Errorf("%v: %+v", on, r)
			}
			if own {
				n[r.ResourceID]++
			}
		}
		if n["p-web"] != 25 || n["a-admin"] != 25 { // five metrics, five windows
			t.Errorf("%v: %v", on, n)
		}
	}
}
