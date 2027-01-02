package collector_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// many is a parent with one installation per name, each with an OpenStack of its own. hang, when it returns true for a host, makes the
// request wait until its own deadline, as a service does that takes the connection and never answers.
func many(t *testing.T, names []string, hang func(host string) bool) (*collector.Collector, *sb, *childFake) {
	t.Helper()
	byVC := map[string]string{}
	var world []client.Object
	cf := &childFake{secrets: map[string]map[string][]byte{}, ann: map[string]map[string]string{}, openErr: map[string]error{},
		instances: map[string][]child.Instance{}, instErr: map[string]error{}}
	for _, n := range names {
		ns, vc, _ := strings.Cut(n, "/")
		f := newOS([]openstacktest.Project{{ID: vc + "-admin", Name: "admin"}, {ID: vc + "-app", Name: "app", Instances: 1, Cores: 2, RAMMiB: 2048, StorageGiB: 10,
			Servers: []openstacktest.Server{{ID: vc + "-srv", VCPUs: 2, RAM: 2048}}, Volumes: []openstacktest.Volume{{ID: vc + "-vol", Size: 10}}}})
		t.Cleanup(f.Close)
		byVC["-x-"+vc+"."+ns+".svc"] = f.Server.Listener.Addr().String()
		if cf.secrets[ns+"/openstack/keystone-keystone-admin"] == nil {
			world = append(world, tenantNS(ns, ns))
			cf.set(ns, "openstack", "keystone-keystone-admin", openrc())
		}
		world = append(world, openstackServices(ns, vc)...)
	}
	k := fake.NewClientBuilder().WithObjects(world...).Build()
	s := newShowback()
	t.Cleanup(s.srv.Close)
	d := &net.Dialer{}
	tr := &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		for name, target := range byVC {
			if strings.Contains(addr, name) {
				return d.DialContext(ctx, network, target)
			}
		}
		return nil, fmt.Errorf("dial %s: no such host", addr)
	}}
	t.Cleanup(tr.CloseIdleConnections)
	return &collector.Collector{
		HealthDial: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if hang != nil && hang(addr) {
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return tr.DialContext(ctx, network, addr)
		},
		Cfg: collector.Config{Org: "default", Blueprint: "openstack", Source: "cmp-usage-collector",
			Interval: 5 * time.Minute, Tick: 30 * time.Second, PerChildTimeout: 10 * time.Second, Capacity: collector.CapacityOff,
			Discovery: discovery.Options{KeystoneService: "keystone-api"},
			Reader: collector.ReaderConfig{Username: "krateo-usage-reader", DomainID: "default", Role: "reader",
				OpenRCSecret: "keystone-keystone-admin", RotationPeriod: 24 * time.Hour},
			Instance: schema.GroupResource{Group: "composition.krateo.io", Resource: "openstacks"}},
		Cache: k, Host: k, Child: cf, Readers: &readersFake{data: map[store.Key]map[string][]byte{}, ann: map[store.Key]map[string]string{}},
		Windows: &store.SecretStore{Reader: k, Writer: k, Namespace: "cmp-usage-readers"},
		Sink:    &showback.Client{BaseURL: s.srv.URL},
		HTTP: &http.Client{Transport: roundTrip(func(r *http.Request) (*http.Response, error) {
			if hang != nil && hang(r.URL.Host) {
				<-r.Context().Done()
				return nil, r.Context().Err()
			}
			return tr.RoundTrip(r)
		})},
		Log:     logr.Discard(),
		Metrics: collector.NewMetrics(prometheus.NewRegistry()),
	}, s, cf
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// windowsOf are the windows showback holds a full set of a tenant's records of (two projects, five metrics).
func windowsOf(s *sb, tenant string) map[int64]bool {
	n, out := map[int64]int{}, map[int64]bool{}
	for _, r := range s.records(tenant) {
		n[r.WindowStart.Unix()]++
	}
	for w, c := range n {
		out[w] = c == 10
	}
	return out
}

// TestHangingInstallationsCostTheOthersNothing runs the real loop on the real clock, in short windows. The hanging installations let the
// collector sign in and then never answer, so each of their attempts takes its whole time, a third of a window. All of them begin to hang
// in the first window, when nobody knows yet which ones do, and the others must complete that window too.
func TestHangingInstallationsCostTheOthersNothing(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		hanging, healthy, concurrency int
		window                        time.Duration
		windows                       int
	}{
		{"more slots than hanging installations", 6, 2, 0, 6 * time.Second, 4},
		{"three times as many hanging ones as slots", 24, 2, 8, 12 * time.Second, 2},
		{"twelve times as many", 24, 4, 2, 12 * time.Second, 3},
	} {
		window := tc.window
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var names []string
			for i := 0; i < tc.hanging; i++ {
				names = append(names, fmt.Sprintf("hang%d/h%d", i, i))
			}
			var well []string
			for i := 0; i < tc.healthy; i++ {
				well = append(well, fmt.Sprintf("well%d", i))
				names = append(names, fmt.Sprintf("well%d/w%d", i, i))
			}
			c, s, _ := many(t, names, func(host string) bool { return strings.Contains(host, ".hang") && strings.HasPrefix(host, "nova-api") })
			c.Cfg.Interval, c.Cfg.Tick, c.Cfg.PerChildTimeout, c.Cfg.Concurrency = window, 300*time.Millisecond, time.Minute, tc.concurrency

			_, first := collector.Window(time.Now(), window)
			time.Sleep(time.Until(first)) // begin with a window
			ctx, stop := context.WithTimeout(context.Background(), time.Duration(tc.windows)*window)
			defer stop()
			if err := c.Start(ctx); err != nil {
				t.Fatal(err)
			}
			for _, tenant := range well {
				got := windowsOf(s, tenant)
				for i := 0; i < tc.windows; i++ {
					if w := first.Add(time.Duration(i) * window); !got[w.Unix()] {
						t.Errorf("%s: window %d of %d is not complete", tenant, i+1, tc.windows)
					}
				}
			}
			hung := 0
			for _, st := range c.Status() {
				if strings.HasPrefix(st.Tenant, "hang") {
					if st.Gaps == 0 || !st.Slow || len(s.records(st.Tenant)) != 0 {
						t.Errorf("control: %s does not hang: %+v", st.Tenant, st)
					}
					hung++
				} else if st.Slow {
					t.Errorf("%s is taken for a hanging one", st.Tenant)
				}
			}
			if hung != tc.hanging {
				t.Errorf("control: %d of %d hang", hung, tc.hanging)
			}
		})
	}
}

// TestAnInstallationThatAnswersAgainIsAskedWithTheOthers: the separation ends with the first answer.
func TestAnInstallationThatAnswersAgainIsAskedWithTheOthers(t *testing.T) {
	var down atomic.Bool
	down.Store(true)
	c, s, _ := many(t, []string{"alice/acme"}, func(host string) bool { return down.Load() && strings.HasPrefix(host, "nova-api") })
	c.Cfg.PerChildTimeout = 500 * time.Millisecond
	c.Tick(context.Background())
	if st := c.Status()[0]; !st.Slow || st.Complete {
		t.Fatalf("control: %+v", st)
	}
	down.Store(false)
	c.Cfg.PerChildTimeout = 10 * time.Second
	c.Tick(context.Background())
	if st := c.Status()[0]; st.Slow || !st.Complete || len(s.records("alice")) != 10 {
		t.Fatalf("%d records, %+v", len(s.records("alice")), st)
	}
}

// TestAQuickFailureIsNotSlow: an installation that refuses at once, or a showback that does not answer, separates nobody.
func TestAQuickFailureIsNotSlow(t *testing.T) {
	c, s, _ := many(t, []string{"alice/acme"}, nil)
	s.down = true
	c.Tick(context.Background())
	if st := c.Status()[0]; st.Slow || st.LastReason != collector.ReasonShowback {
		t.Fatalf("%+v", st)
	}
}

// TestAnAttemptCutShortSaysNothing: when the collector stops in the middle of an attempt, a hanging installation does not count as one that
// answers again, however short the attempt was, and a healthy one does not count as slow, however long it was.
func TestAnAttemptCutShortSaysNothing(t *testing.T) {
	for _, slow := range []bool{true, false} {
		t.Run(fmt.Sprintf("slow before: %t", slow), func(t *testing.T) {
			var down atomic.Bool
			asked := make(chan struct{}, 64)
			c, _, _ := many(t, []string{"alice/acme"}, func(host string) bool {
				hangs := down.Load() && strings.HasPrefix(host, "nova-api")
				if hangs {
					asked <- struct{}{}
				}
				return hangs
			})
			var clock atomic.Int64
			clock.Store(time.Now().Unix())
			c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
			down.Store(slow)
			c.Cfg.PerChildTimeout = 2 * time.Second
			c.Tick(context.Background())
			if st := c.Status()[0]; st.Slow != slow || st.Complete == slow {
				t.Fatalf("control: %+v", st)
			}
			for len(asked) > 0 {
				<-asked
			}
			clock.Add(300)
			down.Store(true)
			c.Cfg.PerChildTimeout = 20 * time.Second // the first deadline is two seconds
			ctx, stop := context.WithCancel(context.Background())
			done := make(chan struct{})
			go func() { c.Tick(ctx); close(done) }()
			<-asked
			if !slow {
				time.Sleep(2500 * time.Millisecond)
			}
			stop()
			<-done
			if st := c.Status()[0]; st.Slow != slow || st.Complete {
				t.Errorf("after an attempt that was cut short: %+v", st)
			}
		})
	}
}

// TestAWindowIsTheOneWhenTheSlotIsFree: an installation that waited for a slot into the next window is recorded in that one, and the
// window it could not be asked in is a gap.
func TestAWindowIsTheOneWhenTheSlotIsFree(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Date(2026, 11, 1, 10, 1, 0, 0, time.UTC).Unix())
	reached, release := make(chan string, 8), make(chan struct{})
	c, s, _ := many(t, []string{"alice/acme", "bert/bertvc"}, func(host string) bool {
		if strings.HasPrefix(host, "nova-api") {
			select {
			case reached <- host:
			default:
			}
			<-release
		}
		return false
	})
	c.Cfg.Concurrency = 1
	c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	done := make(chan struct{})
	go func() { c.Tick(context.Background()); close(done) }()
	second := "alice"
	if strings.Contains(<-reached, ".alice.") {
		second = "bert"
	}
	clock.Add(300)
	close(release)
	<-done
	for _, r := range s.records(second) {
		if got := r.WindowStart.Format("15:04"); got != "10:05" {
			t.Fatalf("%s waited into 10:05 and was recorded in %s", second, got)
		}
	}
	for _, st := range c.Status() {
		if st.Tenant == second && (st.Gaps != 1 || !st.Complete) {
			t.Fatalf("%+v", st)
		}
	}
}

// TestAHangingChildDelaysNoRecordOfAnother: what is asked of a child after the records were sent holds up nobody else.
func TestAHangingChildDelaysNoRecordOfAnother(t *testing.T) {
	c, s, cf := many(t, []string{"alice/acme", "bert/bertvc"}, nil)
	cf.instErr["alice"], cf.instErr["bert"] = errUnreachable, errUnreachable
	var clock atomic.Int64
	clock.Store(time.Date(2026, 11, 1, 10, 1, 0, 0, time.UTC).Unix())
	c.Now = func() time.Time { return time.Unix(clock.Load(), 0).UTC() }
	c.Cfg.Concurrency = 1
	c.Tick(context.Background()) // first contact opens the children for the credential
	clock.Add(300)
	release := make(chan struct{})
	cf.onOpenOf = func(string) { <-release } // both children hang from now on
	done := make(chan struct{})
	go func() { c.Tick(context.Background()); close(done) }()
	deadline := time.Now().Add(5 * time.Second)
	for len(s.records("alice")) < 20 || len(s.records("bert")) < 20 {
		if time.Now().After(deadline) {
			t.Errorf("records while the children hang: %d and %d of 20", len(s.records("alice")), len(s.records("bert")))
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)
	<-done
}

// TestTwoInstallationsOfATenantShareItsMaximum also when they are collected at the same time.
func TestTwoInstallationsOfATenantShareItsMaximum(t *testing.T) {
	c, s, _ := many(t, []string{"alice/one", "alice/two"}, nil)
	slow := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		time.Sleep(300 * time.Millisecond) // both would be counting while the other sends
		s.srv.Config.Handler.ServeHTTP(w, r)
	}))
	defer slow.Close()
	c.Sink = &showback.Client{BaseURL: slow.URL}
	c.Cfg.ResourceRecords = collector.ResourceRecordsConfig{Enabled: true, MaxPerTenant: 3} // each has two resources
	c.Tick(context.Background())
	own := map[string]bool{}
	for _, r := range s.records("alice") {
		if strings.HasSuffix(r.ResourceID, "-srv") || strings.HasSuffix(r.ResourceID, "-vol") {
			own[r.ResourceID] = true
		}
	}
	if len(own) != 3 {
		t.Fatalf("%d resources have rows of their own, want the maximum of 3: %v", len(own), own)
	}
}
