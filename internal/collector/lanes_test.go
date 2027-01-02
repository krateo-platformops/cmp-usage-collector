package collector_test

import (
	"context"
	"fmt"
	"net/http"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/health"
)

// hangingAndWell is six installations that stop answering once hang is set, and three that answer. All have their credential already.
func hangingAndWell(t *testing.T, service string) (c *collector.Collector, s *sb, well []string, hang *atomic.Bool) {
	t.Helper()
	var names []string
	for i := 0; i < 6; i++ {
		names = append(names, fmt.Sprintf("hang%d/h%d", i, i))
	}
	for i := 0; i < 3; i++ {
		well = append(well, fmt.Sprintf("well%d", i))
		names = append(names, fmt.Sprintf("well%d/w%d", i, i))
	}
	hang = &atomic.Bool{}
	c, s, _ = many(t, names, func(host string) bool {
		return hang.Load() && strings.Contains(host, ".hang") && strings.HasPrefix(host, service)
	})
	c.Tick(context.Background())
	for _, st := range c.Status() {
		if !st.Complete {
			t.Fatalf("control: %+v", st)
		}
	}
	hang.Store(true)
	return c, s, well, hang
}

// TestHangingInstallationsCostTheOthersNoSample runs the real loop of the one-minute samples, with a minute of twelve seconds.
func TestHangingInstallationsCostTheOthersNoSample(t *testing.T) {
	t.Parallel()
	const minute, minutes = 12 * time.Second, 3
	c, s, well, _ := hangingAndWell(t, "nova-api")
	c.Cfg.PerChildTimeout = time.Minute
	c.Cfg.Samples = &collector.SamplesConfig{Interval: minute, Concurrency: 2}
	first := time.Now().UTC().Truncate(minute).Add(minute)
	time.Sleep(time.Until(first))
	ctx, stop := context.WithTimeout(context.Background(), minutes*minute-time.Second)
	defer stop()
	if err := c.SamplesRunnable().Start(ctx); err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	s.mu.Lock()
	for _, r := range s.samples {
		got[r.Tenant+r.Minute.UTC().Format(" 15:04:05")]++
	}
	s.mu.Unlock()
	for _, tenant := range well {
		for i := 0; i < minutes; i++ {
			if k := tenant + first.Add(time.Duration(i)*minute).Format(" 15:04:05"); got[k] != 5 {
				t.Errorf("%s: %d of 5 samples", k, got[k])
			}
		}
	}
	for k := range got {
		if strings.HasPrefix(k, "hang") {
			t.Errorf("control: %s has samples", k)
		}
	}
}

// timedHealth remembers when each row was first written.
type timedHealth struct {
	mu  sync.Mutex
	row map[string]health.Record
	at  map[string]time.Time
}

func (s *timedHealth) Write(_ context.Context, rows []health.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range rows {
		if _, ok := s.at[r.RecordID]; !ok {
			s.at[r.RecordID] = time.Now()
		}
		s.row[r.RecordID] = r
	}
	return nil
}

// TestHangingInstallationsChangeNoHealthOfTheOthers runs the real health loop, with a window of twelve seconds: the others' rows are
// there in every window, early in it, and say OK; the hanging ones' rows say that they do not answer.
func TestHangingInstallationsChangeNoHealthOfTheOthers(t *testing.T) {
	t.Parallel()
	const window, windows = 12 * time.Second, 3
	c, _, well, _ := hangingAndWell(t, "keystone-api")
	exp, err := health.ParseExpected("identity=keystone-api,compute=nova-api")
	if err != nil {
		t.Fatal(err)
	}
	c.Cfg.Health = &collector.HealthConfig{Interval: window, Tick: time.Second, PerChildTimeout: time.Minute, ProbeTimeout: 2 * time.Second, Concurrency: 2, Expected: exp}
	sink := &timedHealth{row: map[string]health.Record{}, at: map[string]time.Time{}}
	c.HealthSink = sink
	_, first := collector.Window(time.Now(), window)
	time.Sleep(time.Until(first))
	ctx, stop := context.WithTimeout(context.Background(), windows*window-time.Second)
	defer stop()
	if err := c.HealthRunnable().Start(ctx); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < windows; i++ {
		ws := first.Add(time.Duration(i) * window)
		for _, tenant := range well {
			id := health.RecordID("default", tenant, "openstack", "_service", ws)
			if r := sink.row[id]; r.Status != health.OK {
				t.Errorf("window %d, %s: %q (%s)", i+1, tenant, r.Status, r.Reason)
			} else if late := sink.at[id].Sub(ws); late > window/2 {
				t.Errorf("window %d, %s: written %s after its start", i+1, tenant, late)
			}
		}
		for n := 0; n < 6; n++ {
			if r := sink.row[health.RecordID("default", fmt.Sprintf("hang%d", n), "openstack", "_service", ws)]; r.Status != health.Unknown { // its catalog cannot be read
				t.Errorf("window %d, hang%d: %q (%s)", i+1, n, r.Status, r.Reason)
			}
		}
	}
	if hs := c.HealthStatus(); hs.Gaps != 0 {
		t.Errorf("%+v", hs)
	}
}

// order notes, for the requests to one service, how many hanging ones were asked and have ended, and who else was answered before the
// first of them ended. Tests that use it are decided by this order and not by how fast the machine is.
type order struct {
	mu           sync.Mutex
	asked, ended int
	early        map[string]bool
}

func watch(c *collector.Collector, service string) *order {
	o := &order{early: map[string]bool{}}
	inner := c.HTTP.Transport
	c.HTTP = &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
		if !strings.HasPrefix(r.URL.Host, service) {
			return inner.RoundTrip(r)
		}
		hangs := strings.Contains(r.URL.Host, ".hang")
		if hangs {
			o.mu.Lock()
			o.asked++
			o.mu.Unlock()
		}
		res, err := inner.RoundTrip(r)
		o.mu.Lock()
		defer o.mu.Unlock()
		if hangs {
			o.ended++
		} else if err == nil && o.ended == 0 {
			o.early[r.URL.Host] = true
		}
		return res, err
	})}
	return o
}

func (o *order) now() (asked, ended, early int) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.asked, o.ended, len(o.early)
}

// until waits for a condition. The limit is only there so that a broken test ends.
func until(t *testing.T, what string, ok func() bool) {
	t.Helper()
	for limit := time.Now().Add(3 * time.Minute); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(limit) {
			t.Fatalf("never: %s", what)
		}
	}
}

// without is a cluster that does not show the namespaces with a prefix.
type without struct {
	client.Reader
	prefix string
}

func (w without) List(ctx context.Context, l client.ObjectList, opts ...client.ListOption) error {
	err := w.Reader.List(ctx, l, opts...)
	if nss, ok := l.(*corev1.NamespaceList); ok {
		nss.Items = slices.DeleteFunc(nss.Items, func(n corev1.Namespace) bool { return strings.HasPrefix(n.Name, w.prefix) })
	}
	return err
}

// slotsAreLeft lets hanging installations take both slots of a loop before the others are there. The others must be answered before the
// first hanging attempt has ended, so the slots were left while these attempts went on.
func slotsAreLeft(t *testing.T, c *collector.Collector, service string, well int, dispatch func(context.Context) (wait func())) {
	t.Helper()
	o := watch(c, service)
	all := c.Cache
	c.Cache = without{all, "well"}
	ctx, stop := context.WithCancel(context.Background())
	wait := dispatch(ctx)
	defer func() { stop(); wait() }()
	until(t, "two hanging ones are asked", func() bool { asked, _, _ := o.now(); return asked >= 2 })
	c.Cache = all
	dispatch(ctx)
	until(t, "the others are answered or a hanging attempt has ended", func() bool { _, ended, early := o.now(); return early == well || ended > 0 })
	if asked, ended, early := o.now(); early != well {
		t.Fatalf("%d of %d were answered before the first hanging attempt ended (%d asked, %d ended)", early, well, asked, ended)
	}
}

func TestHangingInstallationsLeaveTheSlotsOfTheSamples(t *testing.T) {
	t.Parallel()
	c, _, well, _ := hangingAndWell(t, "nova-api")
	c.Cfg.PerChildTimeout = 30 * time.Second
	c.Cfg.Samples = &collector.SamplesConfig{Interval: 2 * time.Minute, Concurrency: 2}
	minute := time.Now().UTC().Truncate(time.Minute)
	slotsAreLeft(t, c, "nova-api", len(well), func(ctx context.Context) func() { return collector.DispatchSamples(ctx, c, minute) })
}

func TestHangingInstallationsLeaveTheSlotsOfTheHealth(t *testing.T) {
	t.Parallel()
	c, _, well, _ := hangingAndWell(t, "keystone-api")
	exp, err := health.ParseExpected("identity=keystone-api,compute=nova-api")
	if err != nil {
		t.Fatal(err)
	}
	c.Cfg.Health = &collector.HealthConfig{Interval: 2 * time.Minute, Tick: time.Second, PerChildTimeout: 30 * time.Second, ProbeTimeout: 2 * time.Second, Concurrency: 2, Expected: exp}
	start := time.Now().UTC().Truncate(2 * time.Minute)
	c.Now = func() time.Time { return start } // both rounds are in one window, with all of it left
	slotsAreLeft(t, c, "keystone-api", len(well), func(ctx context.Context) func() { return collector.DispatchHealth(ctx, c) })
}

// TestNoTickWaitsForAHangingOne runs the real loop through three windows while the same hanging attempts go on. A tick that waited for
// them could still serve the second window, if it began in it, but never the third.
func TestNoTickWaitsForAHangingOne(t *testing.T) {
	t.Parallel()
	c, s, well, _ := hangingAndWell(t, "nova-api")
	o := watch(c, "nova-api")
	var clock atomic.Int64
	clock.Store(time.Now().Truncate(5*time.Minute).Unix() + 600)
	c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	c.Cfg.Tick, c.Cfg.PerChildTimeout = 50*time.Millisecond, 30*time.Second
	ctx, stop := context.WithCancel(context.Background())
	ended := make(chan error, 1)
	go func() { ended <- c.Start(ctx) }()
	defer func() {
		stop()
		if err := <-ended; err != nil {
			t.Error(err)
		}
	}()
	for window := 1; window <= 3; window++ {
		served := func() bool {
			for _, tenant := range well {
				if len(s.records(tenant)) < 10*(window+1) { // ten are from before
					return false
				}
			}
			return true
		}
		over := func() bool { _, n, _ := o.now(); return n > 0 }
		until(t, "the window is served or a hanging attempt has ended", func() bool { return served() || over() })
		if over() {
			t.Fatalf("window %d: a hanging attempt ended before the others were served", window)
		}
		clock.Add(300)
	}
}

// TestAKnownHangingOneTakesNoSlotOfTheOthers: after its first attempt an installation that hangs is not asked in a normal slot again.
func TestAKnownHangingOneTakesNoSlotOfTheOthers(t *testing.T) {
	c, s, well, _ := hangingAndWell(t, "nova-api")
	var clock atomic.Int64
	clock.Store(time.Now().Unix() + 600)
	c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	c.Cfg.PerChildTimeout = 3 * time.Second
	c.Tick(context.Background())
	slow := 0
	for _, st := range c.Status() {
		if strings.HasPrefix(st.Tenant, "hang") && st.Slow {
			slow++
		}
	}
	if slow != 6 {
		t.Fatalf("control: %d of 6 are known to hang", slow)
	}
	before := len(s.records(well[0]))
	clock.Add(300)
	c.Cfg.PerChildTimeout = 100 * time.Second // the first deadline is ten seconds
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Tick(ctx); close(done) }()
	time.Sleep(4 * time.Second)
	normal, _ := collector.SlotsInUse(c)
	if normal != 0 {
		t.Errorf("%d normal slots are taken by installations known to hang", normal)
	}
	for _, tenant := range well {
		if n := len(s.records(tenant)); n != before+10 {
			t.Errorf("%s: %d records, want %d", tenant, n, before+10)
		}
	}
	stop()
	<-done
}

// TestAHandedBackCallIsMadeAgain: who was stopped for others is asked again, and only that answer counts.
func TestAHandedBackCallIsMadeAgain(t *testing.T) {
	run := collector.NewRun(1)
	release := make(chan struct{})
	var held sync.WaitGroup
	for i := 0; i < 5; i++ { // one in the normal slot, then four in the slow ones
		held.Add(1)
		go func() {
			defer held.Done()
			run(context.Background(), fmt.Sprint(i), 2*time.Second, func(context.Context) { <-release })
		}()
		time.Sleep(300 * time.Millisecond) // past the first deadline: it has moved to a slow slot, or stays when there is none
	}
	calls, answer := atomic.Int32{}, atomic.Value{}
	done := make(chan bool)
	go func() {
		done <- run(context.Background(), "late", 10*time.Second, func(ctx context.Context) {
			calls.Add(1)
			select {
			case <-time.After(1500 * time.Millisecond):
				answer.Store("whole")
			case <-ctx.Done():
				answer.Store("cut short")
			}
		})
	}()
	close(release)
	if ok := <-done; !ok || answer.Load() != "whole" {
		t.Fatalf("free slots: %v %v", ok, answer.Load())
	}
	held.Wait()

	// The same with every slow slot taken until after the first deadline.
	release = make(chan struct{})
	for i := 0; i < 4; i++ {
		held.Add(1)
		go func() {
			defer held.Done()
			run(context.Background(), fmt.Sprint(i), 2*time.Second, func(context.Context) { <-release })
		}()
		time.Sleep(300 * time.Millisecond)
	}
	calls.Store(0)
	go func() {
		done <- run(context.Background(), "again", 10*time.Second, func(ctx context.Context) {
			calls.Add(1)
			select {
			case <-time.After(1500 * time.Millisecond):
				answer.Store("whole")
			case <-ctx.Done():
				answer.Store("cut short")
			}
		})
	}()
	time.Sleep(1300 * time.Millisecond)
	if calls.Load() != 1 || answer.Load() != "cut short" {
		t.Fatalf("control: %d calls, %v", calls.Load(), answer.Load())
	}
	close(release)
	if ok := <-done; !ok || calls.Load() != 2 || answer.Load() != "whole" {
		t.Fatalf("after %d calls: %v %v", calls.Load(), ok, answer.Load())
	}
	held.Wait()
}

// TestMemoryOfAWaitingAttempt measures what an installation that does not answer costs while it is waited for. The fake OpenStacks run in
// this process too, so the figure is an upper bound.
func TestMemoryOfAWaitingAttempt(t *testing.T) {
	const n = 60
	var names []string
	for i := 0; i < n; i++ {
		names = append(names, fmt.Sprintf("hang%d/h%d", i, i))
	}
	var hang atomic.Bool
	c, _, _ := many(t, names, func(host string) bool { return hang.Load() && strings.HasPrefix(host, "nova-api") })
	c.Cfg.Concurrency, c.Cfg.PerChildTimeout = 64, 100*time.Second
	var clock atomic.Int64
	clock.Store(time.Now().Unix())
	c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	c.Tick(context.Background())
	hang.Store(true)
	clock.Add(300)
	used := func() uint64 {
		var m runtime.MemStats
		runtime.GC()
		runtime.GC()
		runtime.ReadMemStats(&m)
		return m.HeapAlloc + m.StackInuse
	}
	before := used()
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { c.Tick(ctx); close(done) }()
	deadline := time.Now().Add(20 * time.Second)
	for {
		if normal, slow := collector.SlotsInUse(c); normal+slow == n {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("control: not all of them are waited for")
		}
		time.Sleep(50 * time.Millisecond)
	}
	time.Sleep(2 * time.Second)
	after := used()
	stop()
	<-done
	each := (int64(after) - int64(before)) / n / 1024
	t.Logf("MEMORY: %d KiB for each installation that is waited for", each)
	if each > 1024 {
		t.Errorf("%d KiB each, more than 1 MiB", each)
	}
}
