package collector_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

const secretValue = "hunter2-must-never-leave"

// webProject has a total that its listed resources explain, but for 3 GiB of storage.
func webProject() openstacktest.Project {
	return openstacktest.Project{ID: "p-web", Name: "web", Tags: []string{"env:prod", "team:core"},
		Instances: 3, Cores: 7, RAMMiB: 7168, StorageGiB: 43, FloatingIP: 2,
		Servers: []openstacktest.Server{
			{ID: "srv-1", VCPUs: 1, RAM: 1024, Tags: []string{"env=test", "app=a=b"}, Metadata: map[string]string{"owner": "ada", "db_password": secretValue}},
			{ID: "srv-2", VCPUs: 2, RAM: 2048, Tags: []string{"owner=tag"}, Metadata: map[string]string{"owner": "metadata"}},
			{ID: "srv-3", VCPUs: 4, RAM: 4096},
		},
		Volumes:     []openstacktest.Volume{{ID: "vol-1", Size: 20, Metadata: map[string]string{"owner": "ada", "api_token": secretValue}}, {ID: "vol-2", Size: 10}},
		Snapshots:   []openstacktest.Volume{{ID: "snap-1", Size: 10, Metadata: map[string]string{"owner": "bo"}}},
		FloatingIPs: []openstacktest.FloatingIPItem{{ID: "fip-1", Tags: []string{"owner=net", "composition_id=spoof"}}, {ID: "fip-2"}},
	}
}

type rrig struct {
	*rig
	logs *strings.Builder
	// The holders of the Lease before the present process, and the Lease; noLease: there is no leader election.
	turns   int64
	lease   string
	noLease bool
}

// newRR is a rig with one OpenStack (alice's); on switches the records per resource.
func newRR(t *testing.T, on bool) *rrig {
	t.Helper()
	r := newRig(t, collector.CapacityOff, nil)
	if err := r.host.Delete(context.Background(), tenantNS("tenant-bob", "bob")); err != nil {
		t.Fatal(err)
	}
	r.alice.Projects = []openstacktest.Project{{ID: "a-admin", Name: "admin"}, webProject()}
	x := &rrig{rig: r, logs: &strings.Builder{}, lease: "lease"}
	r.col.Log = funcr.New(func(p, a string) { fmt.Fprintln(x.logs, p, a) }, funcr.Options{Verbosity: 5})
	x.col.Turn = x.turnNow()
	x.set(on)
	return x
}

// turnNow is the turn of a process that takes the Lease now.
func (x *rrig) turnNow() func(context.Context) (collector.Turn, error) {
	if x.noLease {
		return nil
	}
	t := collector.Turn{Lease: x.lease, N: x.turns}
	return func(context.Context) (collector.Turn, error) { return t, nil }
}

func (x *rrig) set(on bool) {
	x.col.Cfg.ResourceRecords = collector.ResourceRecordsConfig{Enabled: on, MaxPerTenant: 100, MetadataKeys: []string{"owner"}}
}

// restart is a new process with the same settings and the same stored state.
func (x *rrig) restart() {
	x.turns++
	c := x.col
	x.col = &collector.Collector{Cfg: c.Cfg, Cache: c.Cache, Host: c.Host, Child: c.Child, Readers: c.Readers, Windows: c.Windows, Sink: c.Sink, Turn: x.turnNow(),
		HTTP: c.HTTP, Log: c.Log, Metrics: collector.NewMetrics(prometheus.NewRegistry()), Now: c.Now}
}

func (x *rrig) tick() { x.col.Tick(context.Background()) }

// earlierRelease posts the current window the way 0.14.x does: one row per metric with the project's total, no instance.
func (x *rrig) earlierRelease(t *testing.T) {
	t.Helper()
	ws, we := collector.Window(x.now, 5*time.Minute)
	var recs []showback.UsageRecord
	units := map[string]string{"instances.count": "count", "vcpu.used": "cores", "ram.used": "MiB", "storage.used": "GiB", "floating_ips.count": "count"}
	for _, p := range x.alice.Projects {
		for m, q := range map[string]int{"instances.count": p.Instances, "vcpu.used": p.Cores, "ram.used": p.RAMMiB, "storage.used": p.StorageGiB, "floating_ips.count": p.FloatingIP} {
			tg := map[string]string{} // 0.14.x: every project tag split at the first ":", then the collector's own two over them
			for _, raw := range p.Tags {
				k, v, _ := strings.Cut(raw, ":")
				tg[k] = v
			}
			tg[collector.TagChild], tg[collector.TagProject] = "acme", p.Name
			recs = append(recs, showback.UsageRecord{RecordID: showback.RecordID("cmp-usage-collector", "default", "alice", "openstack", p.ID, m, ws),
				Org: "default", Tenant: "alice", Blueprint: "openstack", ResourceID: p.ID, Metric: m, Quantity: float64(q), Unit: units[m], WindowStart: ws, WindowEnd: we,
				Source: "cmp-usage-collector", Tags: tg})
		}
	}
	if err := x.col.Sink.Post(context.Background(), recs); err != nil {
		t.Fatal(err)
	}
}

// sums adds up what showback holds, per project, metric and window.
func (x *rrig) sums() map[string]float64 {
	out := map[string]float64{}
	for _, r := range x.sb.records("alice") {
		out[r.Tags[collector.TagProject]+" "+r.Metric+" "+r.WindowStart.Format("15:04")] += r.Quantity
	}
	return out
}

// want is what the project totals say for the given windows.
func (x *rrig) want(windows ...string) map[string]float64 {
	out := map[string]float64{}
	for _, w := range windows {
		for _, p := range x.alice.Projects {
			for m, q := range map[string]int{"instances.count": p.Instances, "vcpu.used": p.Cores, "ram.used": p.RAMMiB, "storage.used": p.StorageGiB, "floating_ips.count": p.FloatingIP} {
				out[p.Name+" "+m+" "+w] = float64(q)
			}
		}
	}
	return out
}

func (x *rrig) mustSum(t *testing.T, windows ...string) {
	t.Helper()
	if got, want := x.sums(), x.want(windows...); !reflect.DeepEqual(got, want) {
		t.Fatalf("sums per project, metric and window\n got %v\nwant %v", got, want)
	}
}

func (x *rrig) row(id, metric, window string) *showback.UsageRecord {
	for _, r := range x.sb.records("alice") {
		if r.ResourceID == id && r.Metric == metric && r.WindowStart.Format("15:04") == window {
			return &r
		}
	}
	return nil
}

func customer(tags map[string]string) map[string]string {
	out := map[string]string{}
	for k, v := range tags {
		if !strings.HasPrefix(k, "cmp.krateo.io/") {
			out[k] = v
		}
	}
	return out
}

func TestOffTheRowsAreTheOldRowsPlusTheInstance(t *testing.T) {
	x := newRR(t, false)
	x.earlierRelease(t)
	before := x.sb.records("alice")
	x.tick()
	x.mustSum(t, "10:00")
	after := x.sb.records("alice")
	if len(after) != len(before) {
		t.Fatalf("%d rows, the earlier release had %d", len(after), len(before))
	}
	for i := range after {
		if after[i].RecordID != before[i].RecordID || after[i].Quantity != before[i].Quantity || after[i].CompositionID != aliceUID {
			t.Fatalf("row %+v, before %+v", after[i], before[i])
		}
	}
	if n := len(x.alice.AuditLines("/servers/detail")) + len(x.alice.AuditLines("/volumes/detail")); n != 0 {
		t.Fatalf("switched off, the resources were listed %d times", n)
	}
	var l corev1.SecretList
	if err := x.host.List(context.Background(), &l, client.InNamespace("cmp-usage-readers")); err != nil || len(l.Items) != 1 {
		t.Fatalf("%d windows objects were written, want the one with the last measurement (%v)", len(l.Items), err)
	}
	if got := x.windows(t); strings.Contains(got, `"held"`) || strings.Contains(got, `"done"`) {
		t.Fatalf("switched off, something of single resources is stored: %s", got)
	}
	// Without the filling of past windows nothing is stored at all.
	x = newRR(t, false)
	x.col.Cfg.FillMaxAge = 0
	x.tick()
	if err := x.host.List(context.Background(), &l, client.InNamespace("cmp-usage-readers")); err != nil || len(l.Items) != 0 {
		t.Fatalf("switched off and nothing held, %d windows objects were written (%v)", len(l.Items), err)
	}
}

func TestOnEveryResourceHasItsRowsAndTheSumIsTheTotal(t *testing.T) {
	x := newRR(t, true)
	x.alice.PageMax = 2 // several pages
	x.earlierRelease(t) // the window an update falls into
	x.tick()
	x.mustSum(t, "10:00")
	for id, want := range map[string]map[string]string{
		"srv-1":  {"env": "test", "app": "a=b", "owner": "ada", "team": "core"}, // the resource's env wins over the project's
		"srv-2":  {"env": "prod", "owner": "metadata", "team": "core"},          // metadata wins over a server tag
		"srv-3":  {"env": "prod", "team": "core"},
		"vol-1":  {"env": "prod", "owner": "ada", "team": "core"},
		"snap-1": {"env": "prod", "owner": "bo", "team": "core"},
		"fip-1":  {"env": "prod", "owner": "net", "team": "core"}, // composition_id=spoof is not sent
		"p-web":  {"env": "prod", "team": "core"},
	} {
		m := map[byte]string{'s': "vcpu.used", 'v': "storage.used", 'f': "floating_ips.count", 'p': "storage.used"}[id[0]]
		if id == "snap-1" {
			m = "storage.used"
		}
		r := x.row(id, m, "10:00")
		if r == nil {
			t.Fatalf("no %s row for %s", m, id)
		}
		if got := customer(r.Tags); !reflect.DeepEqual(got, want) || r.CompositionID != aliceUID || r.Tags[collector.TagChild] != "acme" {
			t.Errorf("%s: tags %v, want %v; instance %q", id, got, want, r.CompositionID)
		}
	}
	if q := x.row("p-web", "storage.used", "10:00").Quantity; q != 3 {
		t.Errorf("the project's row carries %v GiB, want the 3 that no resource explains", q)
	}
	if q := x.row("p-web", "vcpu.used", "10:00"); q == nil || q.Quantity != 0 {
		t.Errorf("the project's row of a fully explained total must be there with 0: %+v", q)
	}
	if v := testutil.ToFloat64(x.col.Metrics.TagsNotSent.WithLabelValues("alice", "alice", "acme", "reserved")); v != 1 {
		t.Errorf("reserved tags not sent: %v, want 1", v)
	}
}

// Metadata can hold anything: only listed keys are read out of it, and no name, no unlisted key and no rejected value goes anywhere.
func TestNothingOfMetadataOrNamesLeaves(t *testing.T) {
	x := newRR(t, true)
	const owner = "owner-4711" // a value no other text contains by chance
	x.alice.SetProject("p-web", func(p *openstacktest.Project) {
		p.Servers[0].Metadata["owner"], p.Volumes[0].Metadata["owner"] = owner, owner
		p.Servers[2].Tags = []string{"bad key=" + secretValue, "long=" + strings.Repeat(secretValue, 4)}
	})
	reg := prometheus.NewRegistry()
	x.col.Metrics = collector.NewMetrics(reg)
	x.tick()
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.nextWindow()
	x.tick()
	everything := x.logs.String()
	add := func(v any) { b, _ := json.Marshal(v); everything += string(b) }
	add(x.sb.records(""))
	add(x.col.Status())
	add(x.child.events)
	mf, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range mf {
		everything += m.String()
	}
	w := x.windows(t)
	everything += w
	for _, must := range []string{"srv-1", owner, "UsageTagsNotSent", "cmp_usage_collector_tags_not_sent", `"held"`} { // the control: the text is there
		if !strings.Contains(everything, must) {
			t.Fatalf("control: %q not found, this test sees nothing", must)
		}
	}
	for _, never := range []string{secretValue, "db_password", "api_token", "bad key", openstacktest.SecretName} {
		if strings.Contains(everything, never) {
			t.Errorf("%q left the cloud", never)
		}
	}
	for _, never := range []string{owner, "core", "\"web\"", "OS_"} { // tags, names, credentials: not in the stored windows
		if strings.Contains(w, never) {
			t.Errorf("the stored windows hold %q: %s", never, w)
		}
	}
}

func (x *rrig) windows(t *testing.T) string {
	t.Helper()
	s := &store.SecretStore{Reader: x.host, Writer: x.host, Namespace: "cmp-usage-readers"}
	data, _, err := s.LoadWindows(context.Background(), store.Key{HostNamespace: "alice", VCluster: "acme", InstallNamespace: "openstack"})
	if err != nil {
		t.Fatal(err)
	}
	return collector.DecodeForTest(data)
}

func TestUnreadableTagsHoldOnlyThatServiceAndAreSentLater(t *testing.T) {
	x := newRR(t, true)
	x.tick()
	x.nextWindow() // 10:05
	x.alice.SetFail("/nova/v2.1/servers", http.StatusForbidden)
	x.tick()
	if x.row("p-web", "vcpu.used", "10:05") != nil || x.row("a-admin", "vcpu.used", "10:05") != nil {
		t.Fatal("a compute total was sent although the servers' tags could not be read")
	}
	if x.row("vol-1", "storage.used", "10:05") == nil || x.row("fip-1", "floating_ips.count", "10:05") == nil {
		t.Fatal("the other services were not sent")
	}
	if st := x.state("alice"); st.HeldParts != 2 || st.HeldSince == nil || !st.Complete {
		t.Fatalf("status: %+v", st)
	}
	x.restart() // what is held survives the process
	x.nextWindow()
	// A server of 10:10 did not exist at 10:05; the total of 10:05 did not have it.
	x.alice.SetProject("p-web", func(p *openstacktest.Project) {
		p.Servers = append(p.Servers, openstacktest.Server{ID: "srv-new", VCPUs: 1, RAM: 512, Created: "2026-11-01T10:10:30Z"})
	})
	x.alice.SetFail("/nova/v2.1/servers", 0)
	x.tick()
	if x.row("srv-new", "vcpu.used", "10:05") != nil {
		t.Fatal("a server got a row for a window it did not exist in")
	}
	r := x.row("srv-1", "vcpu.used", "10:05")
	if r == nil || r.Tags["env"] != "test" || r.CompositionID != aliceUID || !r.WindowEnd.Equal(r.WindowStart.Add(5*time.Minute)) {
		t.Fatalf("the held window was not sent with its tags: %+v", r)
	}
	got, want := x.sums(), x.want("10:05")
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if x.state("alice").HeldParts != 0 {
		t.Fatal("still held after it was sent")
	}
	if ev := x.reasons(); !reflect.DeepEqual(ev, []string{"UsageTagsNotSent", "UsageTagsUnreadable", "UsageTagsReadable"}) {
		t.Errorf("events: %v", ev)
	}
	if m := x.child.events[2].Message; m != "The tags of all services can be read again." {
		t.Errorf("the end is reported as %q", m)
	}
}

func (x *rrig) reasons() []string {
	x.child.mu.Lock()
	defer x.child.mu.Unlock()
	var out []string
	for _, e := range x.child.events {
		out = append(out, e.Reason)
	}
	return out
}

func TestAnOldComputeAPIIsUnreadableNotUntagged(t *testing.T) {
	x := newRR(t, true)
	x.alice.OldCompute = true
	x.tick()
	if x.row("srv-1", "vcpu.used", "10:00") != nil || x.row("p-web", "vcpu.used", "10:00") != nil {
		t.Fatal("servers without their tags were sent as if they had none")
	}
	// The other project has no server: an empty list hides no tag, so its total of 0 is sent and only one part is held.
	if r := x.row("a-admin", "vcpu.used", "10:00"); r == nil || r.Quantity != 0 || x.state("alice").HeldParts != 1 {
		t.Fatalf("row %+v, status %+v", r, x.state("alice"))
	}
}

func TestHeldTotalThatNoLongerFitsStaysWhole(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.tick()
	x.nextWindow()
	x.alice.SetFail("/nova/v2.1/servers", 0)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Servers[0].VCPUs, p.Cores = 64, 70 }) // resized since
	x.tick()
	if r := x.row("p-web", "vcpu.used", "10:00"); r == nil || r.Quantity != 7 || x.row("srv-1", "vcpu.used", "10:00") != nil {
		t.Fatalf("held total: %+v", r)
	}
	if v := testutil.ToFloat64(x.col.Metrics.ListExceedsTotal.WithLabelValues("alice", "alice", "acme", "compute")); v != 1 {
		t.Fatalf("list exceeds total: %v", v)
	}
}

// at is the record of one resource, metric and exact window.
func (x *rrig) at(id, metric string, window time.Time) *showback.UsageRecord {
	for _, r := range x.sb.records("alice") {
		if r.ResourceID == id && r.Metric == metric && r.WindowStart.Equal(window) {
			return &r
		}
	}
	return nil
}

func TestHeldTooLongIsSentWholeAndReported(t *testing.T) {
	x := newRR(t, true)
	x.col.Cfg.FillMaxAge = 0 // the day skipped below is no subject here
	first, _ := collector.Window(x.now, 5*time.Minute)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.tick()
	x.now = x.now.Add(24 * time.Hour)
	x.tick()
	if st := x.state("alice"); st.SentWhole != nil || x.at("p-web", "vcpu.used", first) != nil {
		t.Fatalf("sent after exactly 24 hours: %+v", st)
	}
	x.nextWindow()
	x.tick()
	for m, q := range map[string]float64{"instances.count": 3, "vcpu.used": 7, "ram.used": 7168} {
		r := x.at("p-web", m, first)
		if r == nil || r.Quantity != q || r.Tags[collector.TagResourceTags] != collector.ResourceTagsNotRead || r.Tags["env"] != "prod" || r.CompositionID != aliceUID {
			t.Fatalf("%s: want the whole total %v on the project, marked: %+v", m, q, r)
		}
	}
	if r := x.at("p-web", "storage.used", first); r == nil || r.Tags[collector.TagResourceTags] != "" {
		t.Fatalf("control: a part whose tags were read is not marked: %+v", r)
	}
	st := x.state("alice")
	if w := st.SentWhole; w == nil || w.Parts != 2 || !w.FirstWindow.Equal(first) || !w.LastWindow.Equal(first) || st.NotDelivered != 0 {
		t.Fatalf("status: %+v", st)
	}
	l := []string{"alice", "alice", "acme"}
	if whole, lost := testutil.ToFloat64(x.col.Metrics.SentWhole.WithLabelValues(l...)), testutil.ToFloat64(x.col.Metrics.NotDelivered.WithLabelValues(l...)); whole != 2 || lost != 0 {
		t.Fatalf("metrics: sent whole %v, lost %v", whole, lost)
	}
	if !strings.Contains(x.logs.String(), "held totals sent whole") {
		t.Fatal("not in the log")
	}
	ev := x.child.events[len(x.child.events)-1]
	if ev.Reason != "UsageNotSplit" || !strings.Contains(ev.Message, "alice") || !strings.Contains(ev.Message, first.Format(time.RFC3339)) {
		t.Fatalf("event: %+v", ev)
	}
	for _, amount := range []string{"7168", " 7 ", " 3 "} {
		if strings.Contains(ev.Message, amount) {
			t.Fatalf("the event holds an amount: %s", ev.Message)
		}
	}
	x.alice.SetFail("/nova/v2.1/servers", 0)
	x.nextWindow()
	x.tick()
	if ev := x.reasons(); ev[len(ev)-1] != "UsageSplitAgain" {
		t.Fatalf("events: %v", ev)
	}
	x.restart()
	x.nextWindow()
	x.tick()
	if w := x.state("alice").SentWhole; w == nil || w.Parts != 2 {
		t.Fatalf("a restart forgot it: %+v", w)
	}
}

func TestWhatWasSentWholeIsNotSplitLater(t *testing.T) {
	x := newRR(t, true)
	first, _ := collector.Window(x.now, 5*time.Minute)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.tick()
	x.now = x.now.Add(24*time.Hour + 5*time.Minute)
	x.tick()
	x.alice.SetFail("/nova/v2.1/servers", 0) // readable again
	last := x.now
	for i := 0; i < 3; i++ {
		x.nextWindow()
		x.tick()
		x.restart()
	}
	held, _ := collector.Window(last, 5*time.Minute)
	if x.at("srv-1", "vcpu.used", held) == nil {
		t.Fatal("control: a window that waited less than 24 hours is split once the tags can be read")
	}
	sum := 0.0
	for _, r := range x.sb.records("alice") {
		if r.Metric != "vcpu.used" || !r.WindowStart.Equal(first) {
			continue
		}
		sum += r.Quantity
		if r.ResourceID != "p-web" && r.ResourceID != "a-admin" {
			t.Errorf("split afterwards: %+v", r)
		}
	}
	if r := x.at("p-web", "vcpu.used", first); sum != 7 || r == nil || r.Quantity != 7 || r.Tags[collector.TagResourceTags] != collector.ResourceTagsNotRead {
		t.Fatalf("sum %v, record %+v", sum, r)
	}
}

func TestAHeldTotalOfADeletedProjectIsSent(t *testing.T) {
	x := newRR(t, true)
	first, _ := collector.Window(x.now, 5*time.Minute)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.tick()
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.ID = "p-other" })
	x.now = x.now.Add(24*time.Hour + 5*time.Minute)
	x.tick()
	r := x.at("p-web", "vcpu.used", first)
	if r == nil || r.Quantity != 7 || r.Tags[collector.TagResourceTags] != collector.ResourceTagsNotRead {
		t.Fatalf("%+v", r)
	}
	if name, ok := r.Tags[collector.TagProject]; ok {
		t.Fatalf("a project name nobody knows any more: %q", name)
	}
}

func TestWithoutRoomTheOldestAreSentWhole(t *testing.T) {
	if out, lost := collector.OverflowForTest(200000); out == 0 || lost != 0 {
		t.Fatalf("no room: %d to send, then %d dropped", out, lost)
	}
	if out, lost := collector.OverflowForTest(10 * 3 * 288); out != 0 || lost != 0 { // ten projects, a whole day
		t.Fatalf("a day of ten projects has room: %d to send, %d dropped", out, lost)
	}
	x := newRR(t, true)
	first, _ := collector.Window(x.now, 5*time.Minute)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.tick()
	defer collector.SetMaxStoredForTest(collector.StoredSpare + 1)() // room for the notes, for no held part
	x.nextWindow()
	x.tick()
	if r := x.at("p-web", "vcpu.used", first); r == nil || r.Quantity != 7 || r.Tags[collector.TagResourceTags] != collector.ResourceTagsNotRead || x.state("alice").NotDelivered != 0 {
		t.Fatalf("record %+v, status %+v", r, x.state("alice"))
	}
}

func TestListAboveTheTotalCountsAndIsCounted(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Cores = 5 })
	x.tick()
	if r := x.row("p-web", "vcpu.used", "10:00"); r == nil || r.Quantity != 0 || x.sums()["web vcpu.used 10:00"] != 7 {
		t.Fatalf("%+v %v", r, x.sums())
	}
	if v := testutil.ToFloat64(x.col.Metrics.ListExceedsTotal.WithLabelValues("alice", "alice", "acme", "compute")); v != 1 {
		t.Fatalf("list exceeds total: %v", v)
	}
}

func TestSnapshotsTheTotalDoesNotCountGetNoRow(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.StorageGiB = 33 }) // 30 of volumes, 10 of snapshots
	x.tick()
	x.mustSum(t, "10:00")
	if x.row("snap-1", "storage.used", "10:00") != nil || x.row("vol-1", "storage.used", "10:00") == nil {
		t.Fatal("the volumes must have rows, the snapshot none")
	}
}

func TestAboveTheMaximumTheTotalStaysWhole(t *testing.T) {
	x := newRR(t, true)
	x.col.Cfg.ResourceRecords.MaxPerTenant = 5 // 3 servers fit, 3 of storage do not, 2 floating IPs do
	x.tick()
	x.mustSum(t, "10:00")
	if x.row("srv-1", "vcpu.used", "10:00") == nil || x.row("vol-1", "storage.used", "10:00") != nil || x.row("fip-1", "floating_ips.count", "10:00") == nil {
		t.Fatal("a part goes over to the project's row as a whole, the others keep their rows")
	}
	st := x.state("alice")
	if st.PartsOverLimit != 1 || st.Resources != 5 {
		t.Fatalf("status: %+v", st)
	}
	if ev := x.reasons(); !strings.Contains(strings.Join(ev, ","), "UsageResourceLimit") {
		t.Fatalf("events: %v", ev)
	}
	// The list itself is not read to its end either.
	x.col.Cfg.ResourceRecords.MaxPerTenant = 1
	x.alice.PageMax = 1
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
}

// ---- switching, restarting, going back

func TestSwitchedOffInsideAWindowThenBackToTheEarlierRelease(t *testing.T) {
	x := newRR(t, true)
	x.tick()     // 10:00, resource by resource
	x.set(false) // the way back, step 1: off
	x.restart()  // the setting is a new process, still inside 10:00
	x.tick()     //
	x.mustSum(t, "10:00")
	x.nextWindow() // step 2: the window boundary
	x.tick()       // 10:05, totals
	x.mustSum(t, "10:00", "10:05")
	x.earlierRelease(t) // step 3: 0.14.x takes over inside 10:05
	x.mustSum(t, "10:00", "10:05")
	x.nextWindow()
	x.earlierRelease(t)
	x.mustSum(t, "10:00", "10:05", "10:10")
}

// The control for the test above: without its first two steps the window counts twice. This is why the order is documented.
func TestGoingBackWithoutSwitchingOffCountsAWindowTwice(t *testing.T) {
	x := newRR(t, true)
	x.tick()
	x.earlierRelease(t)
	if got, want := x.sums()["web vcpu.used 10:00"], 14.0; got != want {
		t.Fatalf("got %v, want %v (twice 7)", got, want)
	}
}

func TestARestartInsideAWindowDoesNotReadItAgain(t *testing.T) {
	x := newRR(t, true)
	x.tick()
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Servers[0].ID = "srv-9" }) // one deleted, one like it created
	x.restart()
	x.tick()
	x.mustSum(t, "10:00")
	if st := x.state("alice"); !st.Complete {
		t.Fatalf("%+v", st)
	}
}

func TestAPartThatFailedIsReadAgainAndTheOthersAreNot(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetFail("/cinder", http.StatusInternalServerError)
	x.tick()
	if x.state("alice").Complete {
		t.Fatal("complete without storage")
	}
	x.alice.SetFail("/cinder", 0)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Servers[0].ID = "srv-9" })
	x.restart()
	x.now = x.now.Add(30 * time.Second)
	x.tick()
	x.mustSum(t, "10:00")
	if x.row("srv-9", "vcpu.used", "10:00") != nil {
		t.Fatal("the servers were counted a second time")
	}
	if !x.state("alice").Complete {
		t.Fatal("not complete after the retry")
	}
}

func TestAChangedTagReplacesTheRow(t *testing.T) {
	x := newRR(t, true)
	x.col.Windows = &noWindows{} // force a second reading of the same window
	x.tick()
	n := len(x.sb.records("alice"))
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Servers[0].Tags = []string{"env=stage"} })
	x.restart()
	x.tick()
	if got := len(x.sb.records("alice")); got != n || x.row("srv-1", "vcpu.used", "10:00").Tags["env"] != "stage" {
		t.Fatalf("%d rows, had %d", got, n)
	}
	x.mustSum(t, "10:00")
}

type noWindows struct{}

func (*noWindows) LoadWindows(context.Context, store.Key) ([]byte, string, error) {
	return nil, "", nil
}
func (*noWindows) SaveWindows(context.Context, store.Key, []byte, string) (string, error) {
	return "", nil
}

// ---- the instance

func TestInstanceThatCannotBeReadHoldsTheWindows(t *testing.T) {
	x := newRR(t, true)
	x.child.instErr["alice"] = fmt.Errorf("%w: connection refused", child.ErrChildUnreachable)
	x.tick()
	if n := len(x.sb.records("alice")); n != 0 || x.state("alice").HeldParts != 6 || x.state("alice").Instance != collector.InstanceUnknown {
		t.Fatalf("%d records, %+v", n, x.state("alice"))
	}
	delete(x.child.instErr, "alice")
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
	for _, r := range x.sb.records("alice") {
		if r.CompositionID != aliceUID {
			t.Fatalf("%+v", r)
		}
	}
	// Read once: no further window opens the child.
	opens := x.child.openCount()
	x.nextWindow()
	x.tick()
	if x.child.openCount() != opens {
		t.Fatal("the child was opened again for an instance that is known")
	}
}

func TestInstanceUnreadableForADayIsSentWithoutIt(t *testing.T) {
	x := newRR(t, true)
	x.child.instErr["alice"] = fmt.Errorf("%w: connection refused", child.ErrChildUnreachable)
	x.tick()
	x.now = x.now.Add(24*time.Hour + 5*time.Minute)
	x.tick()
	r := x.row("p-web", "vcpu.used", "10:00")
	if r == nil || r.CompositionID != "" || x.sums()["web vcpu.used 10:00"] != 7 || x.state("alice").NotDelivered != 0 {
		t.Fatalf("a total must not be lost for a missing instance: %+v %+v", r, x.state("alice"))
	}
}

func TestNoInstanceSeveralOrRefusedIsSentWithoutAnID(t *testing.T) {
	two := []child.Instance{{UID: aliceUID}, {UID: "b0b00000-0000-4000-8000-000000000002"}}
	for want, set := range map[string]func(*childFake){
		collector.InstanceNone:      func(c *childFake) { c.instances["alice"] = nil },
		collector.InstanceAmbiguous: func(c *childFake) { c.instances["alice"] = two },
		collector.InstanceRefused:   func(c *childFake) { c.instErr["alice"] = child.ErrForbidden },
	} {
		x := newRR(t, false)
		set(x.child)
		x.tick()
		x.mustSum(t, "10:00")
		if st := x.state("alice"); st.Instance != want || st.HeldParts != 0 {
			t.Errorf("%s: %+v", want, st)
		}
		for _, r := range x.sb.records("alice") {
			if r.CompositionID != "" {
				t.Errorf("%s: %+v", want, r)
			}
		}
	}
}

// ---- Events

func TestOneEventPerConditionAndChange(t *testing.T) {
	x := newRR(t, true)
	for i := 0; i < 3; i++ {
		x.tick()
		x.restart()
		x.nextWindow()
	}
	if ev := x.reasons(); !reflect.DeepEqual(ev, []string{"UsageTagsNotSent"}) {
		t.Fatalf("three windows and three processes with the same condition: %v", ev)
	}
	e := x.child.events[0]
	if !e.Warning || e.Instance.UID != aliceUID || e.Instance.Kind != "Openstack" || !strings.Contains(e.Message, "reserved: 1") {
		t.Fatalf("%+v", e)
	}
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.FloatingIPs[0].Tags = nil })
	x.tick()
	x.nextWindow()
	x.tick()
	if ev := x.reasons(); !reflect.DeepEqual(ev, []string{"UsageTagsNotSent", "UsageTagsSent"}) || x.child.events[1].Warning {
		t.Fatalf("%v", ev)
	}
	if m := x.child.events[1].Message; m != "All tags are sent again." {
		t.Fatalf("the end is reported as %q", m)
	}
}

func TestEventsRefusedStopNothingAndAreNotRepeated(t *testing.T) {
	x := newRR(t, true)
	x.child.eventErr = child.ErrForbidden
	x.tick()
	x.mustSum(t, "10:00")
	opens := x.child.openCount()
	x.nextWindow()
	x.tick()
	if x.child.openCount() != opens {
		t.Fatal("a refused Event is asked for again")
	}
	if v := testutil.ToFloat64(x.col.Metrics.Events.WithLabelValues("alice", "alice", "acme", "refused")); v != 1 {
		t.Fatalf("refused: %v", v)
	}
	// A failure that is no answer is tried again.
	y := newRR(t, true)
	y.child.eventErr = errors.New("timeout")
	y.tick()
	y.child.eventErr = nil
	y.nextWindow()
	y.tick()
	if ev := y.reasons(); !reflect.DeepEqual(ev, []string{"UsageTagsNotSent"}) {
		t.Fatalf("%v", ev)
	}
}

func TestAPartialReadingSaysNothingAboutTags(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	x.tick()
	x.nextWindow()
	x.alice.SetFail("/nova", http.StatusInternalServerError) // now the totals fail too
	x.tick()
	for _, r := range x.reasons() {
		if r == "UsageTagsReadable" {
			t.Fatal("reported readable while compute does not answer at all")
		}
	}
}

// ---- the published list of tag keys

func TestPublishedKeys(t *testing.T) {
	x := newRR(t, true)
	x.col.Cfg.ResourceRecords.MetadataKeys = nil
	x.tick()
	if o := x.row("vol-1", "storage.used", "10:00").Tags["owner"]; o != "" {
		t.Fatalf("no list, and metadata was read: %q", o)
	}
	x.col.Cfg.ResourceRecords.Published = &collector.PublishedKeys{Namespace: "krateo-system", Name: "cmp-tag-properties", Key: "keys"}
	refuse := true
	x.col.Host = interceptor.NewClient(x.host.(client.WithWatch), interceptor.Funcs{Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
		if _, ok := o.(*corev1.ConfigMap); ok && refuse {
			return apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, k.Name, nil)
		}
		return c.Get(ctx, k, o, opts...)
	}})
	x.nextWindow()
	x.tick() // which keys are tags is unknown: servers and volumes wait, floating IPs don't
	if x.row("vol-1", "storage.used", "10:05") != nil || x.row("fip-1", "floating_ips.count", "10:05") == nil {
		t.Fatal("an unreadable list must hold what has metadata, and only that")
	}
	if err := x.host.Create(context.Background(), &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "cmp-tag-properties", Namespace: "krateo-system"},
		Data: map[string]string{"keys": "owner,\n costcenter cost.center composition_id bad/key"}}); err != nil {
		t.Fatal(err)
	}
	refuse = false
	x.nextWindow()
	x.tick()
	if x.row("vol-1", "storage.used", "10:05").Tags["owner"] != "ada" || x.row("vol-1", "storage.used", "10:10").Tags["owner"] != "ada" {
		t.Fatal("a published key was not used")
	}
	var keys []string
	for k := range collector.ParseTagKeys("owner,\n costcenter cost.center composition_id bad/key") {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if !reflect.DeepEqual(keys, []string{"cost.center", "costcenter", "owner"}) {
		t.Fatalf("%v", keys)
	}
}

// ---- two processes

func TestASecondWriterOfTheWindowsIsNoticed(t *testing.T) {
	x := newRR(t, true)
	real := x.col.Windows
	x.col.Windows = &raced{Windows: real, before: func() {
		// Another process stores its own windows between this one's read and write.
		k := store.Key{HostNamespace: "alice", VCluster: "acme", InstallNamespace: "openstack"}
		_, rev, _ := real.LoadWindows(context.Background(), k)
		if _, err := real.SaveWindows(context.Background(), k, collector.EncodeForTest(`{"reported":{"tags":"other"}}`), rev); err != nil {
			t.Error(err)
		}
	}}
	x.tick()
	if w := x.windows(t); !strings.Contains(w, "other") {
		t.Fatalf("the other process's content was overwritten: %s", w)
	}
	if v := testutil.ToFloat64(x.col.Metrics.WindowStoreErrors.WithLabelValues("alice", "alice", "acme")); v == 0 {
		t.Fatal("the conflict was not counted")
	}
	x.mustSum(t, "10:00")
}

type raced struct {
	store.Windows
	before func()
	done   bool
}

func (r *raced) SaveWindows(ctx context.Context, k store.Key, data []byte, rev string) (string, error) {
	if !r.done {
		r.done = true
		r.before()
	}
	return r.Windows.SaveWindows(ctx, k, data, rev)
}

func TestAWindowStoreThatIsDownKeepsTheWindowsInMemory(t *testing.T) {
	x := newRR(t, true)
	x.alice.SetFail("/nova/v2.1/servers", http.StatusInternalServerError)
	real := x.col.Windows
	x.col.Windows = &downAfterLoad{Windows: real}
	x.tick()
	x.col.Windows = real
	x.alice.SetFail("/nova/v2.1/servers", 0)
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
}

type downAfterLoad struct{ store.Windows }

func (*downAfterLoad) SaveWindows(context.Context, store.Key, []byte, string) (string, error) {
	return "", store.ErrUnavailable
}

// ---- the bound on what is stored

func TestStoredWindowsAreBoundedOldestGivenUpFirst(t *testing.T) {
	left, lost, size := collector.TrimForTest(200000)
	if lost == 0 || size > 700<<10 || left == 0 {
		t.Fatalf("left %d lost %d size %d", left, lost, size)
	}
	left, lost, _ = collector.TrimForTest(10 * 3 * 288) // ten projects, a whole day
	if lost != 0 || left != 8640 {
		t.Fatalf("a day of ten projects does not fit: left %d lost %d", left, lost)
	}
}

func TestAPartHeldThenSentInTheSameWindowIsNotSentAgain(t *testing.T) {
	x := newRR(t, false)
	k := store.Key{HostNamespace: "alice", VCluster: "acme", InstallNamespace: "openstack"}
	ws, _ := collector.Window(x.now, 5*time.Minute)
	held := fmt.Sprintf(`{"held":[{"w":%d,"p":"p-web","s":"compute","q":[3,7,7168]}]}`, ws.Unix())
	if _, err := x.col.Windows.SaveWindows(context.Background(), k, collector.EncodeForTest(held), ""); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(x.windows(t), `"held"`) {
		t.Fatal("control: nothing is held, this test sees nothing")
	}
	x.tick()
	if n := x.state("alice").HeldParts; n != 0 {
		t.Fatalf("still held although the window was sent: %d", n)
	}
	x.mustSum(t, "10:00")
}

var errUnreachable = fmt.Errorf("%w: connection refused", child.ErrChildUnreachable)

// ids counts the records of a window by the instance they carry.
func (x *rrig) ids(window string) map[string]int {
	out := map[string]int{}
	for _, r := range x.sb.records("alice") {
		if r.WindowStart.Format("15:04") == window {
			out[r.CompositionID]++
		}
	}
	return out
}

func TestOffAnUnreadableInstanceDelaysNothing(t *testing.T) {
	x := newRR(t, false)
	x.child.instErr["alice"] = errUnreachable
	x.tick()
	x.mustSum(t, "10:00")
	if st := x.state("alice"); st.HeldParts != 0 || !st.Complete || st.Instance != collector.InstanceUnknown {
		t.Fatalf("%+v", st)
	}
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
	delete(x.child.instErr, "alice")
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05", "10:10") // also: the records sent once more with the instance took the place of the first ones
	for w, want := range map[string]map[string]int{"10:00": {"": 10}, "10:05": {"": 10}, "10:10": {aliceUID: 10}} {
		if got := x.ids(w); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: records by instance %v, want %v", w, got, want)
		}
	}
	if st := x.state("alice"); st.Instance != collector.InstanceKnown || st.CompositionID != aliceUID {
		t.Errorf("%+v", st)
	}
}

// Each installation is on its own: its child is asked after its records, and TestAHangingChildDelaysNoRecordOfAnother holds for the rest.
func TestOffNoChildIsAskedBeforeItsRecordsAreSent(t *testing.T) {
	r := newRig(t, collector.CapacityOff, nil)
	r.child.instErr["alice"], r.child.instErr["tenant-bob"] = errUnreachable, errUnreachable
	r.col.Tick(context.Background()) // first contact opens the children for the credential, as ever
	r.nextWindow()
	var opens atomic.Int32
	want := map[string]int{"alice": 15, "bob": 10} // three and two projects
	r.child.onOpenOf = func(ns string) {
		opens.Add(1)
		tenant, n := strings.TrimPrefix(ns, "tenant-"), 0
		for _, rec := range r.sb.records(tenant) {
			if rec.WindowStart.Format("15:04") == "10:05" {
				n++
			}
		}
		if n != want[tenant] {
			t.Errorf("the child of %s was opened when %d of its %d records were sent", tenant, n, want[tenant])
		}
	}
	r.col.Tick(context.Background())
	if opens.Load() != 2 {
		t.Fatalf("control: %d children opened, want 2", opens.Load())
	}
}

type brokenWindows struct{}

func (*brokenWindows) LoadWindows(context.Context, store.Key) ([]byte, string, error) {
	return nil, "", store.ErrUnavailable
}
func (*brokenWindows) SaveWindows(context.Context, store.Key, []byte, string) (string, error) {
	return "", store.ErrUnavailable
}

func TestOffAnUnreadableWindowStoreStopsNothing(t *testing.T) {
	x := newRR(t, false)
	x.tick()
	x.col.Windows = &brokenWindows{}
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
	if v := testutil.ToFloat64(x.col.Metrics.WindowStoreErrors.WithLabelValues("alice", "alice", "acme")); v != 2 || !x.state("alice").Complete { // one reading, one writing
		t.Fatalf("errors counted: %v, %+v", v, x.state("alice"))
	}
	x.set(true) // with records per resource nothing is sent blindly, in no window
	x.restart() // as every change of the setting does: what the process before knew is gone
	x.col.Windows = &brokenWindows{}
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
	if r := x.state("alice").LastReason; r != collector.ReasonWindowStore {
		t.Fatalf("reason %q", r)
	}
}

// Switched off by a restart inside a window, and what the process before sent cannot be read: that window is late, never counted twice.
func TestSwitchedOffWithAnUnreadableWindowStoreCountsNothingTwice(t *testing.T) {
	x := newRR(t, true)
	x.tick()
	good := x.col.Windows
	x.set(false)
	x.restart()
	x.col.Windows = &brokenWindows{}
	x.tick()
	x.mustSum(t, "10:00")
	if st := x.state("alice"); st.Complete || st.LastReason != collector.ReasonWindowStore || !strings.Contains(x.logs.String(), "cannot be decided") {
		t.Fatalf("%+v", st)
	}
	x.col.Windows = good
	x.now = x.now.Add(30 * time.Second)
	x.tick() // readable again, still inside the window
	x.mustSum(t, "10:00")
	if !x.state("alice").Complete {
		t.Fatalf("%+v", x.state("alice"))
	}
	x.restart()
	x.nextWindow()
	x.col.Windows = &brokenWindows{}
	x.tick() // the first window of a process: late again
	x.mustSum(t, "10:00")
	x.nextWindow()
	x.tick() // from its second window on, only this process can have sent anything
	x.mustSum(t, "10:00", "10:10")
}

func TestWhatWasHeldIsSentOnceSwitchedOff(t *testing.T) {
	x := newRR(t, true)
	x.child.instErr["alice"] = errUnreachable
	x.tick()
	if n := x.state("alice").HeldParts; n != 6 {
		t.Fatalf("control: held %d, want 6", n)
	}
	x.set(false)
	x.restart()
	x.nextWindow()
	x.tick()
	x.mustSum(t, "10:00", "10:05")
	if n := x.state("alice").HeldParts; n != 0 {
		t.Fatalf("still held: %d", n)
	}
}

// An update must not change a customer's records: with the setting off every project tag of 0.14.x is still there, whatever its form.
func TestOffTheRecordsAreThoseOfTheEarlierReleaseButForTheInstance(t *testing.T) {
	odd := []string{"env:prod", "cost.center:42", "team/unit:a:b", "sp ace:x", "bare", "empty:", ":novalue", "long:" + strings.Repeat("v", 200), "cmp.krateo.io/other:x", "cmp.krateo.io/child:spoofed"}
	for i := 0; i < 60; i++ {
		odd = append(odd, fmt.Sprintf("n%d:%d", i, i))
	}
	bytesOf := func(x *rrig) map[string]string {
		out := map[string]string{}
		for _, r := range x.sb.records("alice") {
			r.CompositionID = ""
			b, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			out[r.RecordID] = string(b)
		}
		return out
	}
	// With the filling of past windows a project's record carries one tag more, and nothing else is different.
	x := newRR(t, false)
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Tags = odd })
	x.earlierRelease(t)
	was := bytesOf(x)
	x.tick()
	for id, b := range bytesOf(x) {
		plain := strings.Replace(b, `,"cmp.krateo.io/project-row":"true"`, "", 1) // never the first tag: cmp.krateo.io/child sorts before it
		if plain == b || plain != was[id] {
			t.Errorf("record changed\n was %s\n  is %s", was[id], b)
		}
	}
	// Switched off, every byte is what it was.
	x = newRR(t, false)
	x.col.Cfg.FillMaxAge = 0
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Tags = odd })
	x.earlierRelease(t)
	before := bytesOf(x)
	x.tick()
	after := bytesOf(x)
	if len(before) != 10 || x.row("p-web", "vcpu.used", "10:00").CompositionID != aliceUID {
		t.Fatalf("control: %d records before, and the new collector must have written over them", len(before))
	}
	for id, b := range before {
		if after[id] != b {
			t.Errorf("record changed\n was %s\n  is %s", b, after[id])
		}
	}
	// The one exception: a key the platform writes itself.
	x.alice.SetProject("p-web", func(p *openstacktest.Project) { p.Tags = append(odd, "composition_id:spoof", "class:gold") })
	x.nextWindow()
	x.tick()
	r := x.row("p-web", "vcpu.used", "10:05")
	if _, ok := r.Tags["composition_id"]; ok || r.Tags["class"] != "" || r.Tags["cost.center"] != "42" {
		t.Fatalf("%v", r.Tags)
	}
	if n := x.state("alice").TagsNotSent["reserved"]; n != 3 { // with the overwritten cmp.krateo.io/child
		t.Fatalf("reserved tags counted: %d", n)
	}
	// Switched on, the contract's form applies, a dot stays, and what is left out is counted.
	x.set(true)
	x.nextWindow()
	x.tick()
	r = x.row("p-web", "vcpu.used", "10:10")
	if _, ok := r.Tags["team/unit"]; ok || r.Tags["cost.center"] != "42" {
		t.Fatalf("%v", r.Tags)
	}
	// reserved: four of the project, one of a floating IP.
	if n := x.state("alice").TagsNotSent; n["key"] != 3 || n["value"] != 1 || n["reserved"] != 5 || n["too_many"] == 0 {
		t.Fatalf("%v", n)
	}
}
