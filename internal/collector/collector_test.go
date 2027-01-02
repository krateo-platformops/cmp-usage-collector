package collector_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/integrity"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// ---- a fake parent: tenant namespaces with vcluster-synced Services ----

func tenantNS(name, tenant string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: tenant}}}
}

func synced(hostNS, vc, cns, name string) *corev1.Service {
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: name + "-x-" + cns + "-x-" + vc, Namespace: hostNS,
			Labels:      map[string]string{discovery.ManagedByLabel: vc},
			Annotations: map[string]string{discovery.ObjectNameAnnot: name, discovery.ObjectNamespaceAnnot: cns}},
		Spec: corev1.ServiceSpec{Type: corev1.ServiceTypeClusterIP, Selector: map[string]string{"app": name}},
	}
}

func openstackServices(hostNS, vc string) []client.Object {
	var out []client.Object
	for _, n := range []string{"keystone-api", "nova-api", "cinder-api", "neutron-server", "glance-api", "placement-api"} {
		out = append(out, synced(hostNS, vc, "openstack", n))
	}
	return out
}

// computePod is a synced nova-compute pod on the host.
func computePod(hostNS, vc, cpu, mem string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "nova-compute-0-x-openstack-x-" + vc, Namespace: hostNS,
			Labels: map[string]string{discovery.ManagedByLabel: vc, "application": "nova", "component": "compute"}},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{
			corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}}}},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}
}

// ---- a fake child: Secrets per host namespace, or an error ----

type childFake struct {
	mu      sync.Mutex
	secrets map[string]map[string][]byte // "<hostns>/<ns>/<name>"
	ann     map[string]map[string]string
	openErr map[string]error
	opens   int // how many times a child was opened, i.e. its kubeconfig read

	instances map[string][]child.Instance // by host namespace; missing: one made-up instance
	instErr   map[string]error
	onOpenOf  func(hostNS string) // called without the lock, so it may wait
	eventErr  error
	events    []child.Event
}

const aliceUID = "a11ce000-0000-4000-8000-000000000001"

func (s *sess) Instances(_ context.Context, ns string, gr schema.GroupResource) ([]child.Instance, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if gr.String() != "openstacks.composition.krateo.io" || ns != "openstack" {
		return nil, nil
	}
	if err := s.c.instErr[s.ns]; err != nil {
		return nil, err
	}
	if l, ok := s.c.instances[s.ns]; ok {
		return l, nil
	}
	return []child.Instance{{APIVersion: "composition.krateo.io/v1-0-0", Kind: "Openstack", Namespace: ns, Name: "os", UID: aliceUID}}, nil
}

func (s *sess) CreateEvent(_ context.Context, e child.Event) error {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	if s.c.eventErr != nil {
		return s.c.eventErr
	}
	s.c.events = append(s.c.events, e)
	return nil
}

type sess struct {
	c  *childFake
	ns string
}

func (c *childFake) Open(_ context.Context, ch discovery.Child) (child.Session, error) {
	c.mu.Lock()
	on := c.onOpenOf
	c.mu.Unlock()
	if on != nil {
		on(ch.HostNamespace)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.opens++
	if err := c.openErr[ch.HostNamespace]; err != nil {
		return nil, err
	}
	return &sess{c: c, ns: ch.HostNamespace}, nil
}

func (s *sess) GetSecret(_ context.Context, ns, name string) (map[string][]byte, map[string]string, error) {
	s.c.mu.Lock()
	defer s.c.mu.Unlock()
	d, ok := s.c.secrets[s.ns+"/"+ns+"/"+name]
	if !ok {
		return nil, nil, fmt.Errorf("%w: %s/%s", child.ErrSecretMissing, ns, name)
	}
	cp := map[string][]byte{}
	for k, v := range d {
		cp[k] = append([]byte(nil), v...)
	}
	return cp, s.c.ann[s.ns+"/"+ns+"/"+name], nil
}

func (c *childFake) set(hostNS, ns, name string, data map[string][]byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if data == nil {
		delete(c.secrets, hostNS+"/"+ns+"/"+name)
		return
	}
	c.secrets[hostNS+"/"+ns+"/"+name] = data
}

func (c *childFake) setOpenErr(hostNS string, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.openErr[hostNS] = err
}

func (c *childFake) openCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.opens
}

// ---- a fake parent-side reader store ----

type readersFake struct {
	mu   sync.Mutex
	data map[store.Key]map[string][]byte
	ann  map[store.Key]map[string]string
	err  error // when set, every Get and Put fails with it (store unavailable)
}

func (f *readersFake) Get(_ context.Context, k store.Key) (map[string][]byte, map[string]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, nil, f.err
	}
	d, ok := f.data[k]
	if !ok {
		return nil, nil, fmt.Errorf("%w: %s", store.ErrMissing, store.Name(k))
	}
	cp := map[string][]byte{}
	for n, v := range d {
		cp[n] = append([]byte(nil), v...)
	}
	return cp, f.ann[k], nil
}

func (f *readersFake) Put(_ context.Context, k store.Key, data map[string][]byte, ann map[string]string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	f.data[k], f.ann[k] = data, ann
	return nil
}

func (f *readersFake) Annotate(_ context.Context, k store.Key, ann map[string]string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return f.err
	}
	if _, ok := f.data[k]; !ok {
		return store.ErrMissing
	}
	cp := map[string]string{}
	for a, v := range f.ann[k] {
		cp[a] = v
	}
	for a, v := range ann {
		cp[a] = v
	}
	f.ann[k] = cp
	return nil
}

func (f *readersFake) get(hostNS, vc string) map[string][]byte {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.data[store.Key{HostNamespace: hostNS, VCluster: vc, InstallNamespace: "openstack"}]
}

func (f *readersFake) drop(hostNS, vc string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	delete(f.data, store.Key{HostNamespace: hostNS, VCluster: vc, InstallNamespace: "openstack"})
}

func (f *readersFake) fail(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

// ---- a fake showback: stores by recordId like ReplacingMergeTree FINAL ----

type sb struct {
	mu       sync.Mutex
	srv      *httptest.Server
	byID     map[string]showback.UsageRecord
	received int
	down     bool
	refuse   int           // answer with this status and store nothing
	lose     bool          // store the records and answer as if that had failed
	loseFrom int           // the same, from this request on (1 is the next one)
	hang     chan struct{} // when set, answer nothing until it is closed
	samples  []showback.SampleRow
}

func newShowback() *sb {
	s := &sb{byID: map[string]showback.UsageRecord{}}
	s.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		hang := s.hang
		s.mu.Unlock()
		if hang != nil {
			<-hang
			return
		}
		s.mu.Lock()
		defer s.mu.Unlock()
		if s.down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		if s.refuse != 0 {
			http.Error(w, "refused", s.refuse)
			return
		}
		b, _ := io.ReadAll(r.Body)
		if r.URL.Path == "/v1/samples" {
			var body struct {
				Rows []showback.SampleRow `json:"rows"`
			}
			if err := json.Unmarshal(b, &body); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			s.samples = append(s.samples, body.Rows...)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		var recs []showback.UsageRecord
		if err := json.Unmarshal(b, &recs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		for _, rec := range recs {
			s.byID[rec.RecordID] = rec
			s.received++
		}
		if s.loseFrom > 1 {
			s.loseFrom--
		} else if s.loseFrom == 1 {
			http.Error(w, "the answer is lost", http.StatusInternalServerError)
			return
		}
		if s.lose {
			http.Error(w, "the answer is lost", http.StatusInternalServerError)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	return s
}

func (s *sb) records(tenant string) []showback.UsageRecord {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []showback.UsageRecord
	for _, r := range s.byID {
		if tenant == "" || r.Tenant == tenant {
			out = append(out, r)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].RecordID < out[j].RecordID })
	return out
}

func newOS(projects []openstacktest.Project) *openstacktest.Fake {
	f := openstacktest.New("admin", "admin-pw")
	f.CatalogHosts = map[string]string{
		"identity":  "http://keystone-api.openstack.svc.cluster.local:5000",
		"compute":   "http://nova-api.openstack.svc.cluster.local:8774",
		"volumev3":  "http://cinder-api.openstack.svc.cluster.local:8776",
		"network":   "http://neutron-server.openstack.svc.cluster.local:9696",
		"image":     "http://glance-api.openstack.svc.cluster.local:9292",
		"placement": "http://placement-api.openstack.svc.cluster.local:8778",
	}
	f.Projects = projects
	f.VCPUs, f.MemoryMB, f.PoolsGiB = 16, 65536, []float64{100}
	return f
}

// dialTo routes each connection to the fake OpenStack of the child whose host namespace the
// dialled name carries (the fakes record the Host header, so the test still sees the name).
func dialTo(byNS map[string]string) *http.Client {
	d := &net.Dialer{}
	return &http.Client{Transport: &http.Transport{DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
		for ns, target := range byNS {
			if strings.Contains(addr, "."+ns+".svc") {
				return d.DialContext(ctx, network, target)
			}
		}
		return nil, fmt.Errorf("dial %s: no such host", addr)
	}}}
}

type rig struct {
	alice, bob *openstacktest.Fake
	sb         *sb
	child      *childFake
	readers    *readersFake
	host       client.Client
	col        *collector.Collector
	now        time.Time
}

func openrc() map[string][]byte {
	return map[string][]byte{
		"OS_AUTH_URL": []byte("http://keystone-api.openstack.svc.cluster.local:5000/keystone/v3"),
		"OS_USERNAME": []byte("admin"), "OS_PASSWORD": []byte("admin-pw"), "OS_PROJECT_NAME": []byte("admin"),
	}
}

func newRig(t *testing.T, capacity string, integ *integrity.Config) *rig {
	t.Helper()
	a := newOS([]openstacktest.Project{
		{ID: "a-admin", Name: "admin"},
		{ID: "p-web", Name: "web", Tags: []string{"env:prod", "cmp.krateo.io/child:spoofed"}, Instances: 2, Cores: 4, RAMMiB: 4096, StorageGiB: 20, FloatingIP: 1},
		// A project named like another tenant: must still be alice's.
		{ID: "p-bob", Name: "bob", Instances: 1, Cores: 1, RAMMiB: 512, StorageGiB: 1},
	})
	b := newOS([]openstacktest.Project{{ID: "b-admin", Name: "admin"}, {ID: "b-app", Name: "app", Instances: 3, Cores: 6, RAMMiB: 6144, StorageGiB: 60}})
	t.Cleanup(a.Close)
	t.Cleanup(b.Close)

	world := []client.Object{tenantNS("alice", "alice"), tenantNS("tenant-bob", "bob")}
	world = append(world, openstackServices("alice", "acme")...)
	world = append(world, openstackServices("tenant-bob", "bobvc")...)
	k := fake.NewClientBuilder().WithObjects(world...).Build()

	s := newShowback()
	t.Cleanup(s.srv.Close)
	cf := &childFake{secrets: map[string]map[string][]byte{}, ann: map[string]map[string]string{}, openErr: map[string]error{},
		instances: map[string][]child.Instance{}, instErr: map[string]error{}}
	cf.set("alice", "openstack", "keystone-keystone-admin", openrc())
	cf.set("tenant-bob", "openstack", "keystone-keystone-admin", openrc())
	rf := &readersFake{data: map[store.Key]map[string][]byte{}, ann: map[store.Key]map[string]string{}}
	r := &rig{alice: a, bob: b, sb: s, child: cf, readers: rf, host: k, now: time.Date(2026, 11, 1, 10, 1, 0, 0, time.UTC)}
	r.col = &collector.Collector{
		Cfg: collector.Config{Org: "default", Blueprint: "openstack", Source: "cmp-usage-collector",
			Interval: 5 * time.Minute, Tick: 30 * time.Second, PerChildTimeout: 10 * time.Second, FillMaxAge: 7 * 24 * time.Hour, Capacity: capacity,
			Discovery: discovery.Options{KeystoneService: "keystone-api"},
			Reader: collector.ReaderConfig{Username: "krateo-usage-reader", DomainID: "default", Role: "reader",
				OpenRCSecret: "keystone-keystone-admin", RotationPeriod: 24 * time.Hour},
			Instance:  schema.GroupResource{Group: "composition.krateo.io", Resource: "openstacks"},
			Integrity: integ, IntegrityServiceName: "cmp-usage-collector"},
		Cache: k, Host: k, Child: cf, Readers: rf,
		Windows: &store.SecretStore{Reader: k, Writer: k, Namespace: "cmp-usage-readers"},
		Sink:    &showback.Client{BaseURL: s.srv.URL},
		HTTP:    dialTo(map[string]string{"alice": a.Server.Listener.Addr().String(), "tenant-bob": b.Server.Listener.Addr().String()}),
		Log:     logr.Discard(),
		Metrics: collector.NewMetrics(prometheus.NewRegistry()),
		Now:     func() time.Time { return r.now },
	}
	return r
}

func (r *rig) state(tenant string) collector.InstallState {
	for _, st := range r.col.Status() {
		if st.Tenant == tenant {
			return st
		}
	}
	return collector.InstallState{}
}

func (r *rig) nextWindow() { r.now = r.now.Add(5 * time.Minute) }

func adminAuths(f *openstacktest.Fake) int {
	return len(f.AuditLines("admin POST /keystone/v3/auth/tokens"))
}

func TestFirstContactBootstrapsThenReaderOnly(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background())
	st := r.state("alice")
	if st.Credential != collector.ModeAdminBootstrap || st.BootstrapCause != "missing" || st.LastResult != "success" {
		t.Fatalf("first contact: %+v", st)
	}
	sec := r.readers.get("alice", "acme")
	if string(sec["OS_USERNAME"]) != "krateo-usage-reader" || len(sec["OS_PASSWORD"]) != 40 || string(sec["OS_PASSWORD"]) != r.alice.UserPassword("krateo-usage-reader") {
		t.Fatal("reader credential not stored in the parent with the Keystone password")
	}
	if adminAuths(r.alice) != 1 {
		t.Fatalf("admin authenticated %d times at bootstrap, want 1", adminAuths(r.alice))
	}
	// Usage was read by the reader, not by admin.
	if n := len(r.alice.AuditLines("admin GET /nova")); n != 0 {
		t.Fatalf("admin read usage %d times", n)
	}
	if v := testutil.ToFloat64(r.col.Metrics.AdminReads.WithLabelValues("alice", "alice", "acme", "missing")); v != 1 {
		t.Fatalf("admin reads: %v", v)
	}
	// Capacity is admin-only under the defaults: reported forbidden, not written.
	if strings.Join(st.Forbidden, ",") != "nova.hypervisor_statistics,cinder.pools" {
		t.Fatalf("forbidden: %v", st.Forbidden)
	}
	for _, rec := range r.sb.records("alice") {
		if strings.HasSuffix(rec.Metric, ".capacity") {
			t.Fatalf("capacity written with a reader: %+v", rec)
		}
	}
	if len(st.ReaderCalls) == 0 || len(st.Overprivileged) != 0 {
		t.Fatalf("probe: %+v over=%v", st.ReaderCalls, st.Overprivileged)
	}

	// Three more windows: reader only, the admin openrc is not read again.
	for i := 0; i < 3; i++ {
		r.nextWindow()
		r.col.Tick(context.Background())
	}
	st = r.state("alice")
	if st.Credential != collector.ModeReader || adminAuths(r.alice) != 1 {
		t.Fatalf("steady state: mode=%s admin auths=%d", st.Credential, adminAuths(r.alice))
	}
	if v := testutil.ToFloat64(r.col.Metrics.CredentialMode.WithLabelValues("alice", "alice", "acme", collector.ModeReader)); v != 1 {
		t.Fatalf("credential_mode{reader}=%v", v)
	}
	if got := len(r.sb.records("alice")); got != 4*15 { // 3 projects x 5 metrics x 4 windows
		t.Fatalf("records: %d", got)
	}
}

func TestInvalidReaderIsRebootstrapped(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background())
	r.alice.SetUserPassword("krateo-usage-reader", "changed-by-the-tenant")
	r.nextWindow()
	r.col.Tick(context.Background())
	st := r.state("alice")
	if st.Credential != collector.ModeAdminBootstrap || st.BootstrapCause != "invalid" || st.LastResult != "success" {
		t.Fatalf("invalid reader: %+v", st)
	}
	if v := testutil.ToFloat64(r.col.Metrics.AdminReads.WithLabelValues("alice", "alice", "acme", "invalid")); v != 1 {
		t.Fatalf("admin reads (invalid): %v", v)
	}
	// Deleting the stored credential: bootstrapped again (missing).
	r.readers.drop("alice", "acme")
	r.nextWindow()
	r.col.Tick(context.Background())
	if st := r.state("alice"); st.BootstrapCause != "missing" || st.Credential != collector.ModeAdminBootstrap {
		t.Fatalf("missing reader: %+v", st)
	}
}

func TestRotation(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background())
	first := string(r.readers.get("alice", "acme")["OS_PASSWORD"])
	r.now = r.now.Add(25 * time.Hour) // past the 24h rotation period
	r.col.Tick(context.Background())
	st := r.state("alice")
	second := string(r.readers.get("alice", "acme")["OS_PASSWORD"])
	if st.BootstrapCause != "rotation" || first == second || r.alice.UserPassword("krateo-usage-reader") != second {
		t.Fatalf("rotation: cause=%s rotated=%v", st.BootstrapCause, first != second)
	}
	r.nextWindow()
	r.col.Tick(context.Background())
	if r.state("alice").Credential != collector.ModeReader {
		t.Fatal("not back to reader after rotation")
	}
}

// The reader lives in the parent: a routine collection reads only the parent-side store and never
// opens the child (never reads its kubeconfig). Bootstrap and rotation do, once each.
func TestRoutineCollectionNeverReadsTheKubeconfig(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	// Nothing to report on the instance: writing an Event opens the child too (TestOneEventPerConditionAndChange). The day skipped below
	// would be a gap to report.
	r.col.Cfg.FillMaxAge = 0
	r.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Tags = []string{"env:prod"} })
	r.col.Tick(context.Background())
	if n := r.child.openCount(); n != 2 { // first contact: alice and bob bootstrap
		t.Fatalf("first contact opened %d children, want 2", n)
	}
	for i := 0; i < 3; i++ {
		r.nextWindow()
		r.col.Tick(context.Background())
	}
	if n := r.child.openCount(); n != 2 {
		t.Fatalf("routine collections opened a child: %d opens after 3 windows, want still 2", n)
	}
	if st := r.state("alice"); st.Credential != collector.ModeReader || st.LastResult != "success" {
		t.Fatalf("steady state: %+v", st)
	}
	if v := testutil.ToFloat64(r.col.Metrics.KubeconfigReads.WithLabelValues("alice", "alice", "acme", "missing")); v != 1 {
		t.Fatalf("kubeconfig_reads_total{missing}=%v, want 1", v)
	}
	// Rotation is due for both after 24h: each is opened exactly once more.
	r.now = r.now.Add(25 * time.Hour)
	r.col.Tick(context.Background())
	if n := r.child.openCount(); n != 4 {
		t.Fatalf("rotation opened %d children in total, want 4", n)
	}
	if st := r.state("alice"); st.BootstrapCause != "rotation" {
		t.Fatalf("rotation: %+v", st)
	}
	// A missing stored credential bootstraps (and so opens the child) again.
	r.readers.drop("alice", "acme")
	r.nextWindow()
	r.col.Tick(context.Background())
	if n := r.child.openCount(); n != 5 {
		t.Fatalf("missing credential: %d opens in total, want 5", n)
	}
	if st := r.state("alice"); st.BootstrapCause != "missing" || st.Credential != collector.ModeAdminBootstrap {
		t.Fatalf("missing credential: %+v", st)
	}
}

// A store that cannot be read is a failed collection, never a reason to open the child or read
// the admin credential.
func TestStoreOutageNeverReadsKubeconfigOrAdmin(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background())
	opens := r.child.openCount()
	r.readers.fail(fmt.Errorf("%w: apiserver unreachable", store.ErrUnavailable))
	r.nextWindow()
	r.col.Tick(context.Background())
	st := r.state("alice")
	if st.Credential != collector.ModeFailed || st.LastReason != collector.ReasonReaderStore {
		t.Fatalf("store outage: %+v", st)
	}
	if r.child.openCount() != opens || adminAuths(r.alice) != 1 {
		t.Fatalf("store outage read the kubeconfig (%d opens, was %d) or the admin openrc (%d admin auths)", r.child.openCount(), opens, adminAuths(r.alice))
	}
}

func TestKeystoneOutageNeverReadsAdmin(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background())
	before := testutil.ToFloat64(r.col.Metrics.AdminReads.WithLabelValues("alice", "alice", "acme", "invalid"))
	r.alice.SetFail("/keystone", http.StatusServiceUnavailable)
	r.nextWindow()
	r.col.Tick(context.Background())
	st := r.state("alice")
	if st.Credential != collector.ModeFailed || st.LastReason != collector.ReasonOpenStack {
		t.Fatalf("outage: %+v", st)
	}
	if testutil.ToFloat64(r.col.Metrics.AdminReads.WithLabelValues("alice", "alice", "acme", "invalid")) != before {
		t.Fatal("a Keystone outage triggered an admin read")
	}
}

func TestNoAdminOpenRCIsCredentialMissing(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.child.set("alice", "openstack", "keystone-keystone-admin", nil)
	r.col.Tick(context.Background())
	if st := r.state("alice"); st.Credential != collector.ModeFailed || st.LastReason != collector.ReasonOpenRC {
		t.Fatalf("%+v", st)
	}
	if len(r.sb.records("alice")) != 0 {
		t.Fatal("records without a credential")
	}
}

func TestCollectStampsParentTenant(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.child.setOpenErr("tenant-bob", fmt.Errorf("%w: connection refused", child.ErrChildUnreachable))
	r.col.Tick(context.Background())
	alice := r.sb.records("alice")
	if len(alice) != 15 {
		t.Fatalf("alice: want 15 records, got %d", len(alice))
	}
	ws := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	for _, rec := range alice {
		if rec.Tenant != "alice" || rec.RecordID != showback.RecordID(rec.Source, rec.Org, rec.Tenant, rec.Blueprint, rec.ResourceID, rec.Metric, rec.WindowStart) || !rec.WindowStart.Equal(ws) {
			t.Fatalf("bad record: %+v", rec)
		}
		if rec.Tags[collector.TagChild] != "acme" {
			t.Fatalf("collector tag overridden by a project tag: %v", rec.Tags)
		}
	}
	if got := r.sb.records("bob"); len(got) != 0 {
		t.Fatalf("records for bob although bob's child is unreachable: %d", len(got))
	}
	if r.state("bob").Credential != collector.ModeFailed {
		t.Fatal("bob's credential mode not failed")
	}
	for _, h := range []string{"keystone-api-x-openstack-x-acme.alice.svc.cluster.local:5000", "nova-api-x-openstack-x-acme.alice.svc.cluster.local:8774",
		"cinder-api-x-openstack-x-acme.alice.svc.cluster.local:8776", "neutron-server-x-openstack-x-acme.alice.svc.cluster.local:9696"} {
		if r.alice.HostCount(h) == 0 {
			t.Errorf("never dialled %s", h)
		}
	}
}

func TestRecollectingAWindowDoesNotDouble(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background())
	first := r.sb.records("")
	c := r.col
	fresh := &collector.Collector{Cfg: c.Cfg, Cache: c.Cache, Child: c.Child, Readers: c.Readers, Windows: c.Windows, Sink: c.Sink, HTTP: c.HTTP, Log: c.Log,
		Metrics: collector.NewMetrics(nil), Now: c.Now}
	before := r.sb.received
	fresh.Tick(context.Background())
	if r.sb.received == before {
		t.Fatal("the restarted collector did not re-send")
	}
	second := r.sb.records("")
	if len(first) != len(second) {
		t.Fatalf("re-collection changed the record set: %d -> %d", len(first), len(second))
	}
	if fresh.Status()[0].Credential != collector.ModeReader {
		t.Fatal("a restarted collector re-read the admin credential although the reader is valid")
	}
}

func TestUnreachableChildIsAGapNotZero(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.child.setOpenErr("tenant-bob", fmt.Errorf("%w: connection refused", child.ErrChildUnreachable))
	for i := 0; i < 3; i++ {
		r.col.Tick(context.Background())
		r.now = r.now.Add(30 * time.Second)
	}
	r.now = time.Date(2026, 11, 1, 10, 5, 1, 0, time.UTC)
	r.col.Tick(context.Background())
	if v := testutil.ToFloat64(r.col.Metrics.Gaps.WithLabelValues("bob", "tenant-bob", "bobvc", "missed")); v != 1 {
		t.Errorf("want 1 missed window, got %v", v)
	}
	if got := r.sb.records("bob"); len(got) != 0 {
		t.Fatalf("zero-filled records for bob: %d", len(got))
	}
}

func TestPartialWindowWritesOnlyMeasured(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background()) // bootstrap while healthy
	r.nextWindow()
	r.alice.SetFail("/cinder", http.StatusInternalServerError)
	r.col.Tick(context.Background())
	if st := r.state("alice"); st.LastResult != "partial" {
		t.Fatalf("want partial, got %+v", st)
	}
	r.nextWindow()
	r.alice.SetFail("/cinder", 0)
	r.col.Tick(context.Background())
	if v := testutil.ToFloat64(r.col.Metrics.Gaps.WithLabelValues("alice", "alice", "acme", "partial")); v != 1 {
		t.Errorf("want 1 partial window, got %v", v)
	}
}

func TestShowbackDownIsRetriedWithinWindow(t *testing.T) {
	r := newRig(t, collector.CapacityOff, nil)
	r.sb.mu.Lock()
	r.sb.down = true
	r.sb.mu.Unlock()
	r.col.Tick(context.Background())
	if v := testutil.ToFloat64(r.col.Metrics.Failures.WithLabelValues("alice", "alice", "acme", collector.ReasonShowback)); v != 1 {
		t.Errorf("showback outage not counted: %v", v)
	}
	r.sb.mu.Lock()
	r.sb.down = false
	r.sb.mu.Unlock()
	r.now = r.now.Add(30 * time.Second)
	r.col.Tick(context.Background())
	if len(r.sb.records("alice")) != 15 {
		t.Fatalf("want 15 records after the retry, got %d", len(r.sb.records("alice")))
	}
}

func integrityCfg() *integrity.Config {
	return &integrity.Config{
		ComputeSelectors: []labels.Selector{labels.SelectorFromSet(labels.Set{"application": "nova", "component": "compute"})},
		BusyCores:        1, CPURatio: 1.5, CPUSlackCores: 1, MemRatio: 1.5, MemSlackMiB: 2048, StorageTolerance: 0.1, ConsecutiveWindows: 3,
	}
}

func TestIntegrityFlagsUnderReportingAfterConsecutiveWindows(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, integrityCfg())
	// bob's OpenStack reports 0 instances / 0 vCPU, while bob's compute pod holds 4 cores, 8 GiB.
	r.bob.Projects = []openstacktest.Project{{ID: "b-admin", Name: "admin"}, {ID: "b-app", Name: "app"}}
	if err := r.host.Create(context.Background(), computePod("tenant-bob", "bobvc", "4", "8Gi")); err != nil {
		t.Fatal(err)
	}
	// alice: honest (5 vCPU reported), compute pod requests 4 cores.
	if err := r.host.Create(context.Background(), computePod("alice", "acme", "4", "4Gi")); err != nil {
		t.Fatal(err)
	}
	flag := func(tenant, ns, vc, check string) float64 {
		return testutil.ToFloat64(r.col.Metrics.IntegrityFlag.WithLabelValues(tenant, ns, vc, check))
	}
	for i := 1; i <= 3; i++ {
		r.col.Tick(context.Background())
		want := 0.0
		if i == 3 {
			want = 1
		}
		for _, ck := range []string{"instances_zero_compute_busy", "vcpu_underreported", "ram_underreported"} {
			if got := flag("bob", "tenant-bob", "bobvc", ck); got != want {
				t.Fatalf("window %d: bob %s flagged=%v, want %v", i, ck, got, want)
			}
		}
		r.nextWindow()
	}
	for _, ck := range []string{"instances_zero_compute_busy", "vcpu_underreported", "ram_underreported", "storage_exceeds_backing"} {
		if flag("alice", "alice", "acme", ck) != 0 {
			t.Fatalf("honest alice flagged on %s", ck)
		}
	}
	st := r.state("bob")
	if st.HostSignals == nil || st.HostSignals.Source != "requests" || st.HostSignals.CPUCores != 4 {
		t.Fatalf("host signals: %+v", st.HostSignals)
	}
	for _, ck := range st.Integrity {
		if ck.Name == "storage_exceeds_backing" && ck.State != integrity.StateNoSignal {
			t.Fatalf("storage check ran without a storage selector: %+v", ck)
		}
	}
	// A flag is never a billing change: bob's records are what bob's OpenStack reported.
	for _, rec := range r.sb.records("bob") {
		if rec.Metric == "vcpu.used" && rec.Quantity != 0 {
			t.Fatalf("a flag changed a record: %+v", rec)
		}
	}
	// Back to plausible: the flag clears on the next window.
	r.bob.Projects[1].Instances, r.bob.Projects[1].Cores, r.bob.Projects[1].RAMMiB = 2, 4, 8192
	r.col.Tick(context.Background())
	if flag("bob", "tenant-bob", "bobvc", "vcpu_underreported") != 0 {
		t.Fatal("flag did not clear once the report became plausible")
	}
}

// count is how many records were received, sent again ones included.
func (s *sb) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.received
}

func (s *sb) setHang(c chan struct{}) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.hang = c
}
