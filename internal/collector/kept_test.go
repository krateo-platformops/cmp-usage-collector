package collector_test

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// What was measured and could not be handed over is sent later, with the figures of its own window.

// total is what showback holds of the web project in a window, over the project's row and those of its resources.
func (x *rrig) total(metric, window string) float64 { return x.sums()["web "+metric+" "+window] }

// resize makes the web project's total and its first server bigger, so every window has figures of its own.
func (x *rrig) resize(vcpus int) {
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Cores = 6 + vcpus; p.Servers[0].VCPUs = vcpus })
}

func TestMeasuredWindowsAreSentWhenShowbackIsBack(t *testing.T) {
	for _, tc := range []struct{ on, restart bool }{{false, false}, {false, true}, {true, false}, {true, true}} {
		x := newRR(t, tc.on)
		x.tick()
		x.sb.down = true
		for i := 2; i <= 3; i++ { // 10:05 and 10:10 with 8 and 9 vCPU
			x.nextWindow()
			x.resize(i)
			x.tick()
			x.tick() // tried again inside the window
		}
		if x.total("vcpu.used", "10:05") != 0 {
			t.Fatal("control: showback is not down")
		}
		if tc.restart {
			x.restart()
		}
		x.sb.down = false
		x.nextWindow()
		x.resize(4)
		x.tick()
		for w, want := range map[string]float64{"10:00": 7, "10:05": 8, "10:10": 9, "10:15": 10} {
			if got := x.total("vcpu.used", w); got != want {
				t.Errorf("%+v: %s has %v vCPU, want %v", tc, w, got, want)
			}
			if got := x.total("storage.used", w); got != 43 {
				t.Errorf("%+v: %s has %v GiB, want 43", tc, w, got)
			}
		}
		if st := x.state("alice"); st.HeldParts != 0 || (!tc.restart && st.Gaps != 0) {
			t.Errorf("%+v: %+v", tc, st)
		}
	}
}

func TestAWindowMeasuredInPartIsStillAGap(t *testing.T) {
	x := newRR(t, false)
	x.tick()
	x.nextWindow()
	x.sb.down = true
	x.alice.SetFail("/cinder", http.StatusServiceUnavailable)
	x.tick()
	x.sb.down = false
	x.alice.SetFail("/cinder", 0)
	x.nextWindow()
	x.tick()
	if got := x.total("vcpu.used", "10:05"); got != 7 {
		t.Errorf("the measured part of 10:05 is not there: %v", got)
	}
	// What was never measured is not recorded as if it had been: only the least that is certain, and marked so.
	if r := x.row("p-web", "storage.used", "10:05"); r == nil || r.Tags[collector.TagFilled] != collector.FilledMinimum {
		t.Errorf("storage of 10:05: %+v", r)
	}
	if r := x.row("p-web", "vcpu.used", "10:05"); r == nil || r.Tags[collector.TagFilled] != "" {
		t.Errorf("control: compute of 10:05 was measured: %+v", r)
	}
	if st := x.state("alice"); st.Gaps != 1 {
		t.Errorf("%+v", st)
	}
}

// TestWhatShowbackFindsWrongIsNotKept: the same batch would be refused for ever.
func TestWhatShowbackFindsWrongIsNotKept(t *testing.T) {
	for status, held := range map[int]bool{http.StatusBadRequest: false, http.StatusUnprocessableEntity: false, http.StatusUnauthorized: true, http.StatusTooManyRequests: true} {
		x := newRR(t, false)
		x.sb.refuse = status
		x.tick()
		if st := x.state("alice"); (st.HeldParts > 0) != held {
			t.Errorf("HTTP %d: %d parts held", status, st.HeldParts)
		}
		x.sb.refuse = 0
		x.nextWindow()
		x.tick()
		if got := x.total("vcpu.used", "10:00") == 7; got != held {
			t.Errorf("HTTP %d: recorded later: %v", status, got)
		}
		if st := x.state("alice"); (st.Gaps == 0) != held {
			t.Errorf("HTTP %d: %+v", status, st)
		}
	}
}

// TestALostAnswerCountsNothingTwice: showback stored the window resource by resource, the answer was lost, and a server is gone when the
// window is sent again. Its row must not stand next to a total that contains it.
func TestALostAnswerCountsNothingTwice(t *testing.T) {
	gone := func(p *openstacktest.Project) {
		p.Instances, p.Cores, p.RAMMiB, p.Servers = 2, 3, 3072, p.Servers[:2] // srv-3 with 4 vCPU is deleted
	}
	t.Run("in a later window", func(t *testing.T) {
		for _, switchOff := range []bool{false, true} {
			x := newRR(t, true)
			x.sb.lose = true
			x.tick()
			if x.row("srv-3", "vcpu.used", "10:00") == nil {
				t.Fatal("control: nothing was stored")
			}
			x.restart()
			x.sb.lose = false
			x.alice.SetProject("p-web", gone)
			x.set(!switchOff)
			x.nextWindow()
			x.tick()
			if got := x.total("vcpu.used", "10:00"); got != 7 {
				t.Errorf("switched off %v: 10:00 has %v vCPU, want 7", switchOff, got)
			}
			if got := x.total("vcpu.used", "10:05"); got != 3 {
				t.Errorf("switched off %v: 10:05 has %v vCPU, want 3", switchOff, got)
			}
		}
	})
	t.Run("in the same window", func(t *testing.T) {
		for _, restart := range []bool{false, true} {
			x := newRR(t, true)
			x.sb.lose = true
			x.tick()
			x.sb.lose = false
			if restart {
				x.restart()
			}
			x.alice.SetProject("p-web", gone)
			x.tick()
			if got := x.total("vcpu.used", "10:00"); got != 3 { // the last reading of a window counts
				t.Errorf("restart %v: 10:00 has %v vCPU, want 3", restart, got)
			}
		}
	})
	t.Run("when the window was never sent before the late send", func(t *testing.T) {
		x := newRR(t, true)
		x.tick()
		x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
		x.nextWindow()
		x.tick() // 10:05 is held: the tags of the servers cannot be read
		if x.row("srv-3", "vcpu.used", "10:05") != nil || x.state("alice").HeldParts == 0 {
			t.Fatalf("control: %+v", x.state("alice"))
		}
		x.alice.SetFail("/nova/v2.1/servers", 0)
		x.sb.loseFrom = 2
		x.nextWindow()
		x.tick() // 10:10 is answered, the answer for 10:05 is lost
		if x.row("srv-3", "vcpu.used", "10:05") == nil || x.state("alice").HeldParts == 0 {
			t.Fatalf("control: %+v", x.state("alice"))
		}
		x.sb.loseFrom = 0
		x.alice.SetProject("p-web", gone)
		x.nextWindow()
		x.tick()
		if got := x.total("vcpu.used", "10:05"); got != 7 {
			t.Errorf("10:05 has %v vCPU, want 7", got)
		}
	})
	t.Run("when the late send is the one without an answer", func(t *testing.T) {
		x := newRR(t, true)
		x.sb.down = true
		x.tick()
		x.sb.down = false
		x.nextWindow()
		x.tick() // the current window, then 10:00: both stored
		x.nextWindow()
		x.sb.down = true
		x.tick() // 10:10 is held
		x.sb.down, x.sb.loseFrom = false, 2
		x.nextWindow()
		x.tick() // 10:15 is answered, the answer for 10:10 is lost
		if x.row("srv-3", "vcpu.used", "10:10") == nil || x.state("alice").HeldParts == 0 {
			t.Fatalf("control: %+v", x.state("alice"))
		}
		x.sb.loseFrom = 0
		x.alice.SetProject("p-web", gone)
		x.nextWindow()
		x.tick()
		if got := x.total("vcpu.used", "10:10"); got != 7 {
			t.Errorf("10:10 has %v vCPU, want 7", got)
		}
	})
}

// TestWhatWasMeasuredIsStoredThoughTheTimeIsOver: a showback that hangs uses up the attempt's time.
func TestWhatWasMeasuredIsStoredThoughTheTimeIsOver(t *testing.T) {
	x := newRR(t, false)
	x.tick()
	x.nextWindow()
	stored := x.col.Windows
	x.col.Windows = timedWindows{stored}
	hang := make(chan struct{})
	x.sb.setHang(hang)
	x.col.Cfg.PerChildTimeout = time.Second
	x.tick()
	close(hang)
	x.sb.setHang(nil)
	x.restart()
	x.col.Windows = stored
	x.col.Cfg.PerChildTimeout = 10 * time.Second
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05", "10:10")
	if r := x.row("p-web", "vcpu.used", "10:05"); r.Tags[collector.TagFilled] != "" {
		t.Errorf("what was measured was not stored: the window had to be filled: %+v", r)
	}
}

// timedWindows refuses what comes after the end of its time, as a real API server's client does.
type timedWindows struct{ store.Windows }

func (w timedWindows) SaveWindows(ctx context.Context, k store.Key, d []byte, rev string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	return w.Windows.SaveWindows(ctx, k, d, rev)
}

// sometimesWindows is a window store that can be made unreadable and unwritable.
type sometimesWindows struct {
	store.Windows
	down bool
}

func (w *sometimesWindows) LoadWindows(ctx context.Context, k store.Key) ([]byte, string, error) {
	if w.down {
		return nil, "", store.ErrUnavailable
	}
	return w.Windows.LoadWindows(ctx, k)
}

func (w *sometimesWindows) SaveWindows(ctx context.Context, k store.Key, d []byte, rev string) (string, error) {
	if w.down {
		return "", store.ErrUnavailable
	}
	return w.Windows.SaveWindows(ctx, k, d, rev)
}

// TestWindowsOfTwoProcessesAreBothSent: the process before stored a window, this one could not read that and has one of its own in memory.
func TestWindowsOfTwoProcessesAreBothSent(t *testing.T) {
	x := newRR(t, false)
	x.tick()
	x.sb.down = true
	x.nextWindow()
	x.tick() // 10:05, stored
	x.restart()
	w := &sometimesWindows{Windows: x.col.Windows, down: true}
	x.col.Windows = w
	x.nextWindow()
	x.tick() // 10:10: the first window of a process that cannot read is not sent, nor kept
	x.nextWindow()
	x.tick() // 10:15, in memory only
	w.down = false
	x.nextWindow()
	x.tick() // 10:20, stored next to what the earlier process left
	if held := x.windows(t); strings.Count(held, `"w":`) < 3*6 {
		t.Errorf("not every window is stored: %s", held)
	}
	x.sb.down = false
	x.nextWindow()
	x.tick()
	// 10:10 was not measured and is filled afterwards, every row of it marked. The others are what was measured.
	got, want := x.sums(), x.want("10:00", "10:05", "10:15", "10:20", "10:25")
	for k, v := range got {
		if !strings.HasSuffix(k, " 10:10") && want[k] != v {
			t.Errorf("%s: %v, want %v", k, v, want[k])
		}
	}
	for k := range want {
		if _, ok := got[k]; !ok {
			t.Errorf("%s is missing", k)
		}
	}
	for _, r := range x.sb.records("alice") {
		if late := r.WindowStart.Format("15:04") == "10:10"; late != (r.Tags[collector.TagFilled] != "") {
			t.Errorf("marked wrongly: %+v", r)
		}
	}
	if !strings.Contains(x.logs.String(), "usage window ended incomplete") || x.state("alice").Gaps != 1 {
		t.Errorf("10:10 must be a gap: %+v", x.state("alice"))
	}
}

// TestAPartHeldThenSentTwiceIsOneRecord: the window was recorded whole, the answer was lost, and it is sent once more later. The id of a
// late record is that of the first one.
func TestAPartHeldThenSentTwiceIsOneRecord(t *testing.T) {
	x := newRR(t, false)
	x.sb.lose = true
	x.tick()
	n := len(x.sb.records("alice"))
	x.sb.lose = false
	x.nextWindow()
	x.tick()
	if got := len(x.sb.records("alice")); n != 10 || got != 20 {
		t.Fatalf("%d records after the first window, %d after both; want 10 and 20", n, got)
	}
	x.mustSum(t, "10:00", "10:05")
}
