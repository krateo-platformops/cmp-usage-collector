package collector_test

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/health"
)

// healthSink is ClickHouse's health table as FINAL sees it (by record_id), or absent.
type healthSink struct {
	mu     sync.Mutex
	byID   map[string]health.Record
	writes int
	down   bool
}

func (s *healthSink) Write(_ context.Context, rows []health.Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.down {
		return &health.WriteError{Reason: health.ReasonCHUnreachable, Err: fmt.Errorf("dial tcp: lookup clickhouse: no such host")}
	}
	s.writes++
	for _, r := range rows {
		s.byID[r.RecordID] = r
	}
	return nil
}

// row returns the tenant's component row of the window.
func (s *healthSink) row(tenant, component string, ws time.Time) health.Record {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.byID[health.RecordID("default", tenant, "openstack", component, ws)]
}

func (s *healthSink) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.byID)
}

func routeDial(byNS map[string]string) func(ctx context.Context, network, addr string) (net.Conn, error) {
	d := &net.Dialer{}
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		for ns, target := range byNS {
			if strings.Contains(addr, "."+ns+".svc") {
				return d.DialContext(ctx, network, target)
			}
		}
		return nil, fmt.Errorf("dial %s: no such host", addr)
	}
}

func withHealth(t *testing.T, r *rig) *healthSink {
	t.Helper()
	exp, err := health.ParseExpected("identity=keystone-api,image=glance-api,compute=nova-api,placement=placement-api," +
		"network=neutron-server,volumev3|block-storage=cinder-api,orchestration=heat-api")
	if err != nil {
		t.Fatal(err)
	}
	r.col.Cfg.Health = &collector.HealthConfig{Interval: time.Minute, Tick: 15 * time.Second, PerChildTimeout: 10 * time.Second,
		ProbeTimeout: 2 * time.Second, Concurrency: 4, Expected: exp}
	s := &healthSink{byID: map[string]health.Record{}}
	r.col.HealthSink = s
	r.col.HealthDial = routeDial(map[string]string{"alice": r.alice.Server.Listener.Addr().String(), "tenant-bob": r.bob.Server.Listener.Addr().String()})
	return s
}

func hwindow(r *rig) time.Time { return r.now.Truncate(time.Minute) }

func TestHealthRowsPerComponentWithTheCMPTenant(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	s := withHealth(t, r)
	r.col.Tick(context.Background()) // the usage loop bootstraps the readers
	before := adminAuths(r.alice)
	r.col.HealthTick(context.Background())

	ws := hwindow(r)
	want := map[string]string{
		"identity": "OK http 200", "image": "OK http 300", "compute": "OK http 401", "placement": "OK http 200",
		"volumev3": "OK http 401", "network": "OK http 200", "_service": "OK worst of components",
	}
	for _, tenant := range []string{"alice", "bob"} {
		for comp, w := range want {
			row := s.row(tenant, comp, ws)
			if row.Status+" "+row.Reason != w || row.Tenant != tenant || row.Org != "default" || row.Blueprint != "openstack" ||
				row.CheckedAt != health.CheckedAt(r.now) {
				t.Fatalf("%s/%s: %+v, want %s", tenant, comp, row, w)
			}
		}
	}
	if s.count() != 2*len(want) {
		t.Fatalf("%d rows, want %d (no row for an unexpected, absent orchestration)", s.count(), 2*len(want))
	}
	// Health reads with the reader only: no admin authentication, no admin read.
	if adminAuths(r.alice) != before {
		t.Fatal("the health evaluation authenticated as admin")
	}
	if n := len(r.alice.AuditLines("krateo-usage-reader POST /keystone/v3/auth/tokens")); n == 0 {
		t.Fatal("catalog not read with the reader")
	}
	hs := r.col.HealthStatus()
	if !hs.Written || hs.LastResult != "success" || hs.Rows != 14 || len(hs.Tenants) != 2 || hs.Tenants[0].Service != health.OK {
		t.Fatalf("status: %+v", hs)
	}
	if v := testutil.ToFloat64(r.col.Metrics.HealthStatus.WithLabelValues("alice", "_service", health.OK)); v != 1 {
		t.Fatalf("health_status gauge: %v", v)
	}

	// The same window again is not rewritten; the next one is, with the same ids per window.
	r.col.HealthTick(context.Background())
	if s.writes != 1 {
		t.Fatalf("writes: %d", s.writes)
	}
	r.now = r.now.Add(time.Minute)
	r.col.HealthTick(context.Background())
	if s.writes != 2 || s.count() != 28 {
		t.Fatalf("next window: writes %d rows %d", s.writes, s.count())
	}
}

func TestHealthBrokenComponentAndWorstOf(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	s := withHealth(t, r)
	r.col.Tick(context.Background())
	r.alice.SetFail("/neutron", http.StatusServiceUnavailable)
	r.alice.SetFail("/glance", http.StatusNotFound)
	r.col.HealthTick(context.Background())
	ws := hwindow(r)
	if row := s.row("alice", "network", ws); row.Status != health.Critical || row.Reason != "http 503" {
		t.Fatalf("network: %+v", row)
	}
	if row := s.row("alice", "image", ws); row.Status != health.Warning || row.Reason != "http 404" {
		t.Fatalf("image: %+v", row)
	}
	if row := s.row("alice", "_service", ws); row.Status != health.Critical {
		t.Fatalf("alice _service: %+v", row)
	}
	if row := s.row("bob", "_service", ws); row.Status != health.OK {
		t.Fatalf("bob _service: %+v", row)
	}

	// Only a Warning left: _service is Warning.
	r.alice.SetFail("/neutron", 0)
	r.now = r.now.Add(time.Minute)
	r.col.HealthTick(context.Background())
	if row := s.row("alice", "_service", hwindow(r)); row.Status != health.Warning {
		t.Fatalf("_service with one Warning: %+v", row)
	}
}

// Glance is deployed in alice's child (its Service exists) but not registered in the catalog:
// the expected component is Critical, and _service with it, though everything that answered is OK.
func TestHealthAbsentExpectedComponent(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	s := withHealth(t, r)
	r.col.Tick(context.Background())
	r.alice.CatalogOmit["image"] = true
	r.col.HealthTick(context.Background())
	ws := hwindow(r)
	img := s.row("alice", "image", ws)
	if img.Status != health.Critical || !strings.Contains(img.Reason, "glance-api") {
		t.Fatalf("image: %+v", img)
	}
	if row := s.row("alice", "_service", ws); row.Status != health.Critical {
		t.Fatalf("_service: %+v", row)
	}
	for _, c := range []string{"identity", "compute", "placement", "network", "volumev3"} {
		if row := s.row("alice", c, ws); row.Status != health.OK {
			t.Fatalf("%s: %+v", c, row)
		}
	}
}

// ClickHouse absent: the write fails, and says so everywhere (metric, /status, error log with the
// Alert's marker); it is retried within the window and a window left unwritten is a gap.
func TestHealthClickHouseAbsentIsAFailure(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	s := withHealth(t, r)
	r.col.Tick(context.Background())
	s.down = true
	r.col.HealthTick(context.Background())
	r.col.HealthTick(context.Background())
	hs := r.col.HealthStatus()
	if hs.Written || hs.LastResult != "failed" || hs.LastReason != health.ReasonCHUnreachable || hs.Attempts != 2 || !strings.Contains(hs.LastError, "no such host") {
		t.Fatalf("status: %+v", hs)
	}
	if v := testutil.ToFloat64(r.col.Metrics.HealthWrites.WithLabelValues("failed", health.ReasonCHUnreachable)); v != 2 {
		t.Fatalf("failed writes: %v", v)
	}
	r.now = r.now.Add(time.Minute)
	s.down = false
	r.col.HealthTick(context.Background())
	hs = r.col.HealthStatus()
	if hs.Gaps != 1 || testutil.ToFloat64(r.col.Metrics.HealthGaps) != 1 || !hs.Written {
		t.Fatalf("after recovery: %+v", hs)
	}
}

// Before the usage loop has bootstrapped the reader there is no credential to read the catalog
// with; health never falls back to the admin openrc. Every expected component is Unknown.
func TestHealthNeverUsesTheAdminCredential(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	s := withHealth(t, r)
	r.col.HealthTick(context.Background())
	ws := hwindow(r)
	if len(r.alice.AuditLines("")) != 0 {
		t.Fatalf("OpenStack contacted without a reader: %v", r.alice.AuditLines(""))
	}
	for _, c := range []string{"identity", "image", "compute", "placement", "network", "volumev3"} {
		row := s.row("alice", c, ws)
		if row.Status != health.Unknown || !strings.Contains(row.Reason, "not bootstrapped") {
			t.Fatalf("%s: %+v", c, row)
		}
	}
	if row := s.row("alice", "_service", ws); row.Status != health.Unknown {
		t.Fatalf("_service: %+v", row)
	}
	if r.readers.get("alice", "acme") != nil || r.child.openCount() != 0 {
		t.Fatal("the health loop bootstrapped a reader or opened the child")
	}
}

// Keystone down: identity is probed at the reader's auth URL (Critical) and the rest Unknown.
func TestHealthKeystoneDown(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	s := withHealth(t, r)
	r.col.Tick(context.Background())
	r.alice.SetFail("/keystone", http.StatusServiceUnavailable)
	r.col.HealthTick(context.Background())
	ws := hwindow(r)
	if row := s.row("alice", "identity", ws); row.Status != health.Critical || row.Reason != "http 503" {
		t.Fatalf("identity: %+v", row)
	}
	if row := s.row("alice", "image", ws); row.Status != health.Unknown || !strings.Contains(row.Reason, "catalog unavailable") {
		t.Fatalf("image: %+v", row)
	}
	if row := s.row("alice", "_service", ws); row.Status != health.Critical {
		t.Fatalf("_service: %+v", row)
	}
}

// A health loop without its configuration or its sink ends the start with an error, not with a panic.
func TestHealthLoopWithoutConfigurationRefusesToStart(t *testing.T) {
	for name, col := range map[string]*collector.Collector{
		"no configuration": {},
		"no sink":          {Cfg: collector.Config{Health: &collector.HealthConfig{Interval: time.Minute, Tick: time.Second}}},
	} {
		if err := col.HealthRunnable().Start(context.Background()); err == nil {
			t.Errorf("%s: Start returned no error", name)
		}
	}
}
