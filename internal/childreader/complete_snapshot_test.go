package childreader

import (
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	dynfake "k8s.io/client-go/dynamic/fake"
	"k8s.io/client-go/kubernetes"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// A window is written only from a complete snapshot: an answer from the parent that is empty or partial where the last known one was
// not keeps the last known state, and nothing is written from a snapshot taken before the blueprint records were read.

// counter reads one labelled counter of a registry.
func counter(t *testing.T, reg *prometheus.Registry, name, label, value string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != name {
			continue
		}
		for _, m := range mf.GetMetric() {
			for _, l := range m.GetLabel() {
				if l.GetName() == label && l.GetValue() == value {
					return m.GetCounter().GetValue()
				}
			}
		}
	}
	return 0
}

// kindEnv is a child whose pods name their composition only by Kind (the id is not among the compositions the child lists), so their
// application comes from the blueprint records.
func kindEnv(t *testing.T) (*env, *fakeAPI, *prometheus.Registry) {
	t.Helper()
	e := newEnv(t)
	reg := prometheus.NewRegistry()
	e.r.Metrics = NewMetrics(reg)
	api := e.addChild("uid-parent", "alice")
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}, "Db": {Blueprint: "db"}}
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{
		pod("apps", "web", map[string]string{CompositionIDLabel: "ghost-web", CompositionKindLabel: "WebApp"}, "500m", "1Gi", old),
		pod("apps", "db", map[string]string{CompositionIDLabel: "ghost-db", CompositionKindLabel: "Db"}, "500m", "1Gi", old),
	}
	return e, api, reg
}

// run takes the first snapshot, lets change run, then polls until the 10:00-10:05 window closes.
func runChanged(e *env, change func()) {
	e.r.Step(ctxBG)
	e.r.Wait()
	change()
	for i := 0; i < 6; i++ {
		e.minute()
	}
}

func unattributedRows(e *env) []string {
	var out []string
	for k := range usageBy(e, MetricCPU) {
		if strings.HasPrefix(k, "_unattributed|") {
			out = append(out, k)
		}
	}
	return out
}

func TestAnEmptyBlueprintRecordReadKeepsTheKnownMapping(t *testing.T) {
	e, _, reg := kindEnv(t)
	runChanged(e, func() { e.parent.kinds = map[string]KindEntry{} })
	cpu := usageBy(e, MetricCPU)
	if _, ok := cpu["web-app|ghost-web|10:00"]; !ok {
		t.Fatalf("an empty read of the records changed the attribution: %v", keys(cpu))
	}
	if u := unattributedRows(e); len(u) != 0 {
		t.Errorf("unattributed rows after an empty read: %v", u)
	}
	if n := counter(t, reg, "child_reader_refresh_failures_total", "what", "records_empty"); n < 1 {
		t.Errorf("the empty read was not counted (%v)", n)
	}
}

func TestAPartialBlueprintRecordReadKeepsWhatIsNotReadable(t *testing.T) {
	e, _, reg := kindEnv(t)
	// The record of web-app exists but cannot be read now (it is being rewritten); db is read.
	runChanged(e, func() {
		e.parent.kinds = map[string]KindEntry{"Db": {Blueprint: "db"}}
		e.parent.unread = []string{"web-app"}
	})
	cpu := usageBy(e, MetricCPU)
	if _, ok := cpu["web-app|ghost-web|10:00"]; !ok {
		t.Fatalf("a record that exists but is not readable has no Kind: %v", keys(cpu))
	}
	if _, ok := cpu["db|ghost-db|10:00"]; !ok {
		t.Fatalf("the readable record is missing: %v", keys(cpu))
	}
	if u := unattributedRows(e); len(u) != 0 {
		t.Errorf("a record that is not readable now changed the attribution: %v", u)
	}
	if n := counter(t, reg, "child_reader_refresh_failures_total", "what", "records_partial"); n < 1 {
		t.Errorf("the partial read was not counted (%v)", n)
	}
}

// A record that is really gone (deleted: absent and not reported unreadable) still stops attributing its Kind.
func TestARecordThatIsReallyGoneIsNotKept(t *testing.T) {
	e, _, _ := kindEnv(t)
	runChanged(e, func() { e.parent.kinds = map[string]KindEntry{"Db": {Blueprint: "db"}} })
	cpu := usageBy(e, MetricCPU)
	if len(unattributedRows(e)) == 0 {
		t.Fatalf("a deleted record kept attributing: %v", keys(cpu))
	}
	if _, ok := cpu["db|ghost-db|10:00"]; !ok {
		t.Fatalf("the remaining record stopped attributing: %v", keys(cpu))
	}
	if u := unattributedRows(e); len(u) != 1 {
		t.Errorf("only the deleted record's Kind may be unattributed: %v", u)
	}
}

// A process that has not yet read the records (a restart while the read fails) takes no snapshot and writes nothing; once it reads them
// the next windows are written with their application.
func TestNoSnapshotBeforeTheBlueprintRecordsAreRead(t *testing.T) {
	e, api, reg := kindEnv(t)
	e.parent.kindsErr = errors.New("apiserver blip")
	for i := 0; i < 3; i++ {
		e.minute()
	}
	if api.calls != 0 {
		t.Fatalf("the child was read %d times before the records were", api.calls)
	}
	e.sink.mu.Lock()
	wrote := len(e.sink.usage) + len(e.sink.observed)
	e.sink.mu.Unlock()
	if wrote != 0 {
		t.Fatalf("%d rows written before the records were read", wrote)
	}
	if n := counter(t, reg, "child_reader_polls_total", "result", "incomplete"); n < 1 {
		t.Errorf("the deferred snapshots were not counted (%v)", n)
	}
	e.parent.kindsErr = nil
	for i := 0; i < 7; i++ {
		e.minute()
	}
	cpu := usageBy(e, MetricCPU)
	if _, ok := cpu["web-app|ghost-web|10:00"]; !ok {
		t.Fatalf("no window written once the records were read: %v", keys(cpu))
	}
	if u := unattributedRows(e); len(u) != 0 {
		t.Errorf("unattributed rows: %v", u)
	}
}

// A known child whose composition is listed without its tenant label for a moment keeps its state and its rows; a composition that is
// really gone (not listed) is still removed and its rows ended.
func TestAChildListedWithoutItsLabelIsKeptAndARemovedOneStillEndsItsRows(t *testing.T) {
	e := newEnv(t)
	reg := prometheus.NewRegistry()
	e.r.Metrics = NewMetrics(reg)
	e.addChild("uid-1", "alice")
	e.addChild("uid-2", "bob")
	e.r.Step(ctxBG)
	e.r.Wait()
	open := []showback.ResourceRevision{{Tenant: "alice", ResourceID: "uid-x", Metric: "m", Type: showback.TypeManagedResource, StartedAt: t0.Add(-time.Hour), RevisionStart: t0.Add(-time.Hour)}}

	// alice's composition is listed but its namespace does not carry the label: not a child at this moment.
	e.parent.children = e.parent.children[1:]
	e.parent.unlab = []string{"uid-1"}
	e.sink.mu.Lock()
	e.sink.revs = nil
	e.sink.open = map[string][]showback.ResourceRevision{} // nothing for the normal diff to end
	e.sink.mu.Unlock()
	e.minute()
	e.minute() // a label that stays gone for two listings is still not a removal
	if len(e.r.states) != 2 {
		t.Fatalf("a child listed without its label was removed: %d states", len(e.r.states))
	}
	if len(e.r.closing) != 0 {
		t.Error("a child listed without its label was queued for ending")
	}
	for _, r := range e.sink.revs {
		if r.EndedAt != nil {
			t.Errorf("rows ended for a child that is still there: %+v", r)
		}
	}
	if n := counter(t, reg, "child_reader_refresh_failures_total", "what", "children_unlabelled"); n < 1 {
		t.Errorf("not counted (%v)", n)
	}
	for _, ro := range e.sink.rosters {
		if len(ro.Tenants) == 1 {
			t.Errorf("a roster without a tenant that is still there: %+v", ro)
		}
	}

	// alice's composition is gone: not listed at all.
	e.parent.unlab = nil
	e.sink.mu.Lock()
	e.sink.open["alice"] = open
	e.sink.revs = nil
	e.sink.mu.Unlock()
	e.minute() // not listed once: kept until the next listing confirms it
	if len(e.r.states) != 2 {
		t.Fatalf("a child missing from one listing was removed at once: %d states", len(e.r.states))
	}
	e.sink.mu.Lock()
	e.sink.open["alice"] = open
	e.sink.revs = nil
	e.sink.mu.Unlock()
	e.minute()
	if len(e.r.states) != 1 {
		t.Fatalf("a removed child kept its state: %d", len(e.r.states))
	}
	// The fake sink does not remember what it was sent, so bob's own open revision is posted again every minute (open, never ended);
	// what matters is that alice's row is ended exactly once and nothing of bob is.
	var aliceRows, aliceEnded, bobEnded int
	for _, r := range e.sink.revs {
		switch {
		case r.Tenant == "alice":
			aliceRows++
			if r.EndedAt != nil {
				aliceEnded++
			}
		case r.EndedAt != nil:
			bobEnded++
		}
	}
	if aliceRows != 1 || aliceEnded != 1 {
		t.Errorf("a removed child's rows were not ended exactly once (rows %d, ended %d): %+v", aliceRows, aliceEnded, e.sink.revs)
	}
	if bobEnded != 0 {
		t.Errorf("a row of a child that is still there was ended: %+v", e.sink.revs)
	}
}

// The blueprint-record unreadable report, on the real records: a record that is present but unusable is listed, one that is not a record
// or that is fine is not.
func TestUnreadableRecordsAreReportedOnTheRealMapper(t *testing.T) {
	cs := kubefakeWithRecords()
	p := &KubeParent{CS: cs}
	kinds, unreadable, err := p.KindMap(ctxBG)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := kinds["WebApp"]; !ok || len(kinds) != 1 {
		t.Errorf("kinds %v", kinds)
	}
	if len(unreadable) != 1 || unreadable[0] != "rewriting" {
		t.Errorf("unreadable %v", unreadable)
	}
}

func kubefakeWithRecords() kubernetes.Interface {
	cm := func(name string, data map[string]string) *corev1.ConfigMap {
		return &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: blueprintindex.Namespace}, Data: data}
	}
	return kubefake.NewSimpleClientset(
		cm(blueprintindex.RecordPrefix+"web-app", map[string]string{blueprintindex.KeyChartURL: "oci://r/web-app"}),
		cm(blueprintindex.RecordPrefix+"rewriting", map[string]string{blueprintindex.KeyChartURL: "oci://r/other", blueprintindex.KeyApprovedMetering: "bogus"}),
		cm("unrelated", nil),
	)
}

// A state that does not end is not silent: the empty read is logged at first and then once an hour, with the time since when, and the
// mapping stays.
func TestAnEmptyRecordReadThatLastsIsLoggedOnceAnHour(t *testing.T) {
	e, _, _ := kindEnv(t)
	var lines []string
	e.r.Log = funcr.New(func(prefix, args string) { lines = append(lines, args) }, funcr.Options{})
	e.r.Step(ctxBG)
	e.r.Wait()
	e.parent.kinds = map[string]KindEntry{}
	for i := 0; i < 125; i++ {
		e.minute()
	}
	n := 0
	for _, l := range lines {
		if strings.Contains(l, "keeping the known mapping") && strings.Contains(l, "since") {
			n++
		}
	}
	if n != 3 {
		t.Fatalf("logged %d times in 125 minutes, want 3 (at first, then hourly): %v", n, lines)
	}
	if _, ok := usageBy(e, MetricCPU)["web-app|ghost-web|10:00"]; !ok {
		t.Error("the known mapping did not stay")
	}
}

// The version of a composition changes inside a window (its composition kind moves to a new version): the usage of
// the window is ONE record per id, with the whole quantity.
func TestAVersionChangeInsideAWindowKeepsTheWholeWindow(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-parent", "alice")
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{
		pod("krateo-system", "portal", nil, "1", "2Gi", old), // the child platform itself: by namespace, whatever the version
		pod("apps", "loose", nil, "500m", "1Gi", old),
	}
	e.r.Step(ctxBG) // 10:00:30 and 10:01:30, 10:02:30 on the old version
	e.r.Wait()
	e.minute()
	e.minute()
	e.parent.mu.Lock()
	e.parent.children[0].APIVersion = "composition.krateo.io/v0-3-0" // the new version, from here on
	e.parent.mu.Unlock()
	for i := 0; i < 5; i++ {
		e.minute()
	}
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	byID := map[string]showback.UsageRecord{}
	for _, u := range e.sink.usage {
		if !u.WindowStart.Equal(t0) {
			continue
		}
		if prev, dup := byID[u.RecordID]; dup {
			t.Fatalf("two records of one window under one id (the second would replace the first): %+v and %+v", prev, u)
		}
		byID[u.RecordID] = u
	}
	var cpu float64
	for _, u := range byID {
		if u.Metric == MetricCPU {
			cpu += u.Quantity
		}
	}
	var obs float64
	for _, o := range e.sink.observed {
		if o.Feed == showback.FeedCompute && o.Metric == MetricCPU && o.WindowStart.Equal(t0) {
			obs = o.Quantity
		}
	}
	if obs == 0 || !near(cpu, obs) {
		t.Errorf("stored cpu %v, observed %v: the stored window differs from the observed one", cpu, obs)
	}
}

// Rows of one window that differ only in blueprint version or registry are merged into one record: summed, with the version and
// registry of the larger part (the later version on a tie).
func TestRowsThatDifferOnlyInVersionAreOneRecord(t *testing.T) {
	win := t0
	b := func(v, reg string) Bucket {
		return Bucket{CompositionID: "c1", Blueprint: "web-app", Version: v, Registry: reg}
	}
	c := Closed{Start: win, End: win.Add(5 * time.Minute), PieceStart: win, PieceEnd: win.Add(5 * time.Minute), Rows: []Row{
		{Bucket: b("v1", ""), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.2, Basis: BasisMax},
		{Bucket: b("v2", "unknown"), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.8, Basis: BasisRequests},
		{Bucket: b("v1", ""), Metric: MetricMemory, Unit: UnitGiB, Quantity: 1, Basis: BasisMax},
	}}
	recs := UsageRecords(c, "org", "host-meter", "alice")
	if len(recs) != 2 {
		t.Fatalf("%d records: %+v", len(recs), recs)
	}
	var cpu, mem showback.UsageRecord
	for _, r := range recs {
		if r.Metric == MetricCPU {
			cpu = r
		} else {
			mem = r
		}
	}
	if !near(cpu.Quantity, 1.0) || cpu.BlueprintVersion != "v2" || cpu.Tags["blueprint_version"] != "v2" || cpu.Tags["registry"] != "unknown" || cpu.Tags["basis"] != BasisRequests {
		t.Errorf("merged cpu record: %+v", cpu)
	}
	if !near(mem.Quantity, 1) || mem.BlueprintVersion != "v1" || mem.Tags["basis"] != BasisMax {
		t.Errorf("a single row changed: %+v", mem)
	}
	if want := showback.RecordIDForPiece("host-meter", "org", "alice", "web-app", "c1", MetricCPU, win, win, "c1", ""); cpu.RecordID != want {
		t.Errorf("the record id changed: %s want %s", cpu.RecordID, want)
	}
}

// The version of the merged record is that of the version with the larger SUM, not of the single largest row.
func TestTheMergedVersionIsThatOfTheLargerSum(t *testing.T) {
	win := t0
	b := func(v string) Bucket { return Bucket{CompositionID: "c1", Blueprint: "web-app", Version: v} }
	c := Closed{Start: win, End: win.Add(5 * time.Minute), PieceStart: win, PieceEnd: win.Add(5 * time.Minute), Rows: []Row{
		{Bucket: b("v1"), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.4, Basis: BasisRequests},
		{Bucket: b("v2"), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.5, Basis: BasisRequests},
		{Bucket: b("v1"), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.4, Basis: BasisRequests},
	}}
	recs := UsageRecords(c, "org", "host-meter", "alice")
	if len(recs) != 1 || !near(recs[0].Quantity, 1.3) || recs[0].BlueprintVersion != "v1" {
		t.Errorf("want one record of 1.3 with version v1 (0.8 against 0.5): %+v", recs)
	}
	// Equal sums: the later version.
	c.Rows = []Row{{Bucket: b("v1"), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.5, Basis: BasisRequests}, {Bucket: b("v2"), Metric: MetricCPU, Unit: UnitCore, Quantity: 0.5, Basis: BasisRequests}}
	if recs = UsageRecords(c, "org", "host-meter", "alice"); len(recs) != 1 || recs[0].BlueprintVersion != "v2" {
		t.Errorf("a tie must give the later version: %+v", recs)
	}
}

// The real mapper: the composition kind changes version while the reader lists. The old version is no longer served and
// the new one answers EMPTY without an error, then answers whole. The children are kept through the empty answer, with their state and
// rows, and the same child answers afterwards; a listing that stays empty for two reads is a removal.
func TestAKindChangingVersionNeverRemovesTheChildren(t *testing.T) {
	e := newEnv(t)
	cs := kubefakeNamespaces()
	res := func(v string) *metav1.APIResourceList {
		return &metav1.APIResourceList{GroupVersion: "composition.krateo.io/" + v, APIResources: []metav1.APIResource{
			{Name: "selfservicekrateos", Kind: "SelfserviceKrateo", Namespaced: true, Verbs: []string{"list"}}}}
	}
	gvr := func(v string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: CompositionGroup, Version: v, Resource: "selfservicekrateos"}
	}
	parent := func(serve string, objs ...runtime.Object) *KubeParent {
		fakeDisc(cs, res(serve))
		dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
			map[schema.GroupVersionResource]string{gvr(serve): "SelfserviceKrateoList", MeterDefinitionGVR: "MeterDefinitionList"}, objs...)
		return &KubeParent{CS: cs, Dyn: dyn, Disc: cs.Discovery()}
	}
	both := func(v string) []runtime.Object {
		return []runtime.Object{skObj(v, "sk-alice", "tenant-alice", "u-a", nil), skObj(v, "sk-bob", "tenant-bob", "u-b", nil)}
	}
	e.r.Parent = parent("v0-2-1", both("v0-2-1")...)
	e.r.Step(ctxBG)
	e.r.Wait()
	if len(e.r.states) != 2 {
		t.Fatalf("%d children before the change", len(e.r.states))
	}
	before := e.r.states[types.UID("u-a")]

	e.r.Parent = parent("v0-3-0") // the old version is gone, the new one is still empty
	e.minute()
	if len(e.r.states) != 2 || len(e.r.closing) != 0 {
		t.Fatalf("an empty answer while the kind changed version removed the children: %d states, closing %v", len(e.r.states), e.r.closing)
	}
	last := e.sink.rosters[len(e.sink.rosters)-1]
	if strings.Join(last.Tenants, ",") != "alice,bob" {
		t.Errorf("the roster lacks customers during the change: %+v", last)
	}

	e.r.Parent = parent("v0-3-0", both("v0-3-0")...) // then the list is complete
	e.minute()
	if len(e.r.states) != 2 || e.r.states[types.UID("u-a")] != before {
		t.Fatal("the child did not come back as the same child, with its state")
	}

	e.r.Parent = parent("v0-3-0") // empty and staying empty: confirmed by the second read
	e.minute()
	e.minute()
	if len(e.r.states) != 0 {
		t.Errorf("an answer that stays empty was never accepted: %d states", len(e.r.states))
	}
}

func kubefakeNamespaces() *kubefake.Clientset {
	return kubefake.NewSimpleClientset(
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-alice", Labels: map[string]string{TenantUserLabel: "alice"}}},
		&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-bob", Labels: map[string]string{TenantUserLabel: "bob"}}},
	)
}

// Every field of a bucket (or of a row) either is in the record id, and then two rows that differ in it are two records, or is not, and then
// two rows that differ only in it are ONE record: never two records under one id.
func TestEveryFieldOfARowIsInTheIDOrMerged(t *testing.T) {
	win := t0
	base := Bucket{CompositionID: "c1", Blueprint: "web-app", Version: "v1", Registry: ""}
	mk := func(b Bucket, metric, class string) Row {
		return Row{Bucket: b, Metric: metric, Unit: UnitCore, Class: class, Quantity: 1, Basis: BasisRequests}
	}
	same := func(mut func(*Bucket)) []Row {
		b := base
		mut(&b)
		return []Row{mk(base, MetricCPU, ""), mk(b, MetricCPU, "")}
	}
	cases := []struct {
		field string
		rows  []Row
		want  int
	}{
		{"Version (not in the id)", same(func(b *Bucket) { b.Version = "v2" }), 1},
		{"Registry (not in the id)", same(func(b *Bucket) { b.Registry = "unknown" }), 1},
		{"Basis (not in the id)", []Row{mk(base, MetricCPU, ""), {Bucket: base, Metric: MetricCPU, Unit: UnitCore, Quantity: 1, Basis: BasisMax}}, 1},
		{"Blueprint (in the id)", same(func(b *Bucket) { b.Blueprint = "other" }), 2},
		{"CompositionID (in the id)", same(func(b *Bucket) { b.CompositionID = "c2" }), 2},
		{"Scope (in the id, when no composition)", []Row{mk(Bucket{Blueprint: "x", Scope: "ns-a/x"}, MetricCPU, ""), mk(Bucket{Blueprint: "x", Scope: "ns-b/x"}, MetricCPU, "")}, 2},
		{"Metric (in the id)", []Row{mk(base, MetricCPU, ""), mk(base, MetricMemory, "")}, 2},
		{"Class (in the id, volumes)", []Row{mk(base, MetricPVC, "fast"), mk(base, MetricPVC, "slow")}, 2},
		{"Defaulted (not in the id, a tag)", []Row{mk(base, MetricCPU, ""), {Bucket: base, Metric: MetricCPU, Unit: UnitCore, Quantity: 1, Basis: BasisRequests, Defaulted: true}}, 1},
		{"Tags (not in the id, the same for every row of a composition)", []Row{{Bucket: base, Metric: MetricCPU, Unit: UnitCore, Quantity: 1, Basis: BasisRequests, Tags: map[string]string{"team": "red"}},
			{Bucket: base, Metric: MetricCPU, Unit: UnitCore, Quantity: 1, Basis: BasisMax, Tags: map[string]string{"team": "red"}}}, 1},
	}
	for _, tc := range cases {
		recs := UsageRecords(Closed{Start: win, End: win.Add(5 * time.Minute), PieceStart: win, PieceEnd: win.Add(5 * time.Minute), Rows: tc.rows}, "org", "host-meter", "alice")
		ids := map[string]bool{}
		for _, r := range recs {
			if ids[r.RecordID] {
				t.Errorf("%s: two records under one id", tc.field)
			}
			ids[r.RecordID] = true
		}
		if len(recs) != tc.want {
			t.Errorf("%s: %d records, want %d", tc.field, len(recs), tc.want)
		}
		if strings.HasPrefix(tc.field, "Defaulted") && (len(recs) != 1 || recs[0].Tags[TagDefaults] != TagDefaultsLimitRange) {
			t.Errorf("%s: the merged record lost the tag: %+v", tc.field, recs)
		}
	}
}

func countLines(lines []string, parts ...string) int {
	n := 0
next:
	for _, l := range lines {
		for _, p := range parts {
			if !strings.Contains(l, p) {
				continue next
			}
		}
		n++
	}
	return n
}

// A namespace that stays without its label, and a first read of the records that keeps failing, log at first and then once an hour; the
// counters count every time.
func TestAConditionThatLastsIsLoggedOnceAnHour(t *testing.T) {
	// A child listed without its label for good.
	e := newEnv(t)
	reg := prometheus.NewRegistry()
	e.r.Metrics = NewMetrics(reg)
	var mu sync.Mutex
	var lines []string
	e.r.Log = funcr.New(func(prefix, args string) { mu.Lock(); lines = append(lines, args); mu.Unlock() }, funcr.Options{})
	e.addChild("uid-1", "alice")
	e.addChild("uid-2", "bob")
	e.r.Step(ctxBG)
	e.r.Wait()
	e.parent.children = e.parent.children[1:]
	e.parent.unlab = []string{"uid-1"}
	for i := 0; i < 125; i++ {
		e.minute()
	}
	mu.Lock()
	nLabel := countLines(lines, "without its tenant label", "since")
	mu.Unlock()
	if n := nLabel; n != 3 {
		t.Errorf("a label that stays gone was logged %d times in 125 minutes, want 3 (at first, then hourly)", n)
	}
	if n := counter(t, reg, "child_reader_refresh_failures_total", "what", "children_unlabelled"); n < 120 {
		t.Errorf("the counter must count every refresh: %v", n)
	}

	// A first read of the blueprint records that keeps failing.
	e2 := newEnv(t)
	reg2 := prometheus.NewRegistry()
	e2.r.Metrics = NewMetrics(reg2)
	var lines2 []string
	e2.r.Log = funcr.New(func(prefix, args string) { mu.Lock(); lines2 = append(lines2, args); mu.Unlock() }, funcr.Options{})
	e2.addChild("uid-1", "alice")
	e2.addChild("uid-2", "bob")
	e2.parent.kindsErr = errors.New("records unreadable")
	e2.r.Step(ctxBG)
	e2.r.Wait()
	for i := 0; i < 125; i++ {
		e2.minute()
	}
	mu.Lock()
	snapLines := append([]string(nil), lines2...)
	mu.Unlock()
	if n := countLines(snapLines, "snapshot not taken"); n != 3 {
		t.Errorf("a first read that keeps failing logged %d snapshot lines in 125 minutes, want 3: %v", n, snapLines)
	}
	if n := counter(t, reg2, "child_reader_polls_total", "result", "incomplete"); n < 200 {
		t.Errorf("every deferred poll must be counted: %v", n)
	}
}
