package childreader

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func usageBy(e *env, metric string) map[string]showback.UsageRecord {
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	out := map[string]showback.UsageRecord{}
	for _, u := range e.sink.usage {
		if u.Metric == metric {
			out[u.Blueprint+"|"+u.CompositionID+"|"+u.WindowStart.Format("15:04")] = u
		}
	}
	return out
}

// runWindow polls once a minute from 10:00:30 to 10:06:30 so the 10:00-10:05 window closes.
func runWindow(e *env) {
	e.r.Step(ctxBG)
	e.r.Wait()
	for i := 0; i < 6; i++ {
		e.minute()
	}
}

func TestComputeAttributionPerComposition(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-parent", "alice")
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}, "Openstack": {Blueprint: "openstack", Adapter: true}}
	api.comps = append(api.comps, composition("WebApp", "shop", "comp-shop", "v1-0-0"), composition("Openstack", "os", "comp-os", "v2-0-0"), composition("Mystery", "m", "comp-m", "v1"))
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{
		pod("apps", "shop-a", map[string]string{CompositionIDLabel: "comp-shop"}, "500m", "1Gi", old),
		pod("apps", "shop-b", map[string]string{CompositionIDLabel: "comp-shop"}, "500m", "1Gi", old),
		pod("krateo-system", "portal", nil, "250m", "512Mi", old),                                                // the child composition itself
		pod("krateo-system", "forged", map[string]string{CompositionIDLabel: "comp-shop"}, "250m", "512Mi", old), // still the child itself
		pod("apps", "loose", nil, "100m", "256Mi", old),                                                          // unlabelled
		pod("apps", "ghost", map[string]string{CompositionIDLabel: "nobody"}, "100m", "256Mi", old),              // unknown id
		pod("apps", "nova", map[string]string{CompositionIDLabel: "comp-os"}, "4", "8Gi", old),                   // adapter-metered
		pod("apps", "myst", map[string]string{CompositionIDLabel: "comp-m"}, "100m", "256Mi", old),               // kind not in a record
	}
	// Ephemeral and init containers are ignored.
	api.pods[0].Spec.InitContainers = []corev1.Container{{Name: "init", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")}}}}
	api.pods[0].Spec.EphemeralContainers = []corev1.EphemeralContainer{{EphemeralContainerCommon: corev1.EphemeralContainerCommon{Name: "dbg", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("8")}}}}}
	// A pod that is not running is not billed.
	done := pod("apps", "done", map[string]string{CompositionIDLabel: "comp-shop"}, "2", "2Gi", old)
	done.Status.Phase = corev1.PodSucceeded
	api.pods = append(api.pods, done)

	runWindow(e)

	cpu := usageBy(e, MetricCPU)
	check := func(key string, want float64) {
		t.Helper()
		u, ok := cpu[key]
		if !ok {
			t.Fatalf("no cpu row %q in %v", key, keys(cpu))
		}
		if !near(u.Quantity, want) {
			t.Errorf("%s: %v want %v", key, u.Quantity, want)
		}
		if u.Source != "host-meter" || u.Tenant != "alice" || u.Org != "org" {
			t.Errorf("%s: %+v", key, u)
		}
	}
	check("web-app|comp-shop|10:00", 1.0)             // two pods of 500m
	check("selfservice-krateo|uid-parent|10:00", 0.5) // portal + forged label, by namespace
	check("_unattributed||10:00", 0.2)                // loose + ghost
	check("_unattributed|comp-m|10:00", 0.1)          // known composition, unknown kind
	if _, ok := cpu["openstack|comp-os|10:00"]; ok {
		t.Error("an adapter-metered workload produced compute rows")
	}
	if u := cpu["web-app|comp-shop|10:00"]; u.BlueprintVersion != "v1-0-0" || u.Tags["basis"] != BasisRequests || u.Tags["composition_id"] != "comp-shop" {
		t.Errorf("tags %+v", u)
	}
	if u := cpu["_unattributed|comp-m|10:00"]; u.Tags["registry"] != "unknown" {
		t.Errorf("registry tag %+v", u.Tags)
	}
	if u := cpu["_unattributed||10:00"]; u.ResourceID != ResourceUnattributed || u.CompositionID != "" {
		t.Errorf("unattributed %+v", u)
	}
	// Observed compute = every pod the child listed that is running and not adapter-metered.
	var obs float64
	e.sink.mu.Lock()
	for _, o := range e.sink.observed {
		if o.Feed == showback.FeedCompute && o.Metric == MetricCPU && o.WindowStart.Equal(t0) {
			obs = o.Quantity
		}
	}
	e.sink.mu.Unlock()
	var attributed float64
	for k, u := range cpu {
		if strings.HasSuffix(k, "|10:00") {
			attributed += u.Quantity
		}
	}
	if !near(obs, attributed) || !near(obs, 1.0+0.5+0.2+0.1) {
		t.Errorf("observed %v attributed %v", obs, attributed)
	}
}

func keys[V any](m map[string]V) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	return out
}

func TestUsedWinsOverRequestedWhenMetricsAreServed(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	api.metricsOn = true
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{pod("apps", "busy", map[string]string{CompositionIDLabel: "c1"}, "100m", "1Gi", old), pod("apps", "idle", map[string]string{CompositionIDLabel: "c1"}, "100m", "1Gi", old)}
	api.usage = map[string]PodUsage{
		"apps/busy": {CPU: map[string]float64{"main": 0.7}, MemGiB: map[string]float64{"main": 0.5}},
		"apps/idle": {CPU: map[string]float64{"main": 0.01}, MemGiB: map[string]float64{"main": 0.1}},
	}
	runWindow(e)
	cpu := usageBy(e, MetricCPU)
	var got *showback.UsageRecord
	for _, u := range cpu {
		if u.CompositionID == "" && u.Tenant == "alice" && u.WindowStart.Equal(t0) {
			c := u
			got = &c
		}
	}
	if got == nil {
		t.Fatalf("no row: %v", keys(cpu))
	}
	if !near(got.Quantity, 0.8) || got.Tags["basis"] != BasisMax { // max(0.1,0.7) + max(0.1,0.01)
		t.Errorf("%+v", got)
	}
	mem := usageBy(e, MetricMemory)
	for _, u := range mem {
		if !u.WindowStart.Equal(t0) {
			continue
		}
		if !near(u.Quantity, 2) { // requests 1Gi each beat the used 0.5/0.1
			t.Errorf("memory %+v", u)
		}
	}
}

func TestMetricsFailureFallsBackToRequestsAndKeepsTheSnapshot(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	api.metricsOn = true
	api.metricsErr = errors.New("boom")
	api.pods = []corev1.Pod{pod("apps", "p", nil, "1", "1Gi", t0.Add(-time.Hour))}
	runWindow(e)
	for _, u := range usageBy(e, MetricCPU) {
		if u.Tags["basis"] != BasisRequests {
			t.Errorf("%+v", u)
		}
	}
	if len(e.sink.heartbeats("compute", "ok")) == 0 {
		t.Error("a metrics read failure must not fail the snapshot")
	}
}

func TestHeartbeatOnlyAfterACompleteSnapshotAndWithTheFailureClass(t *testing.T) {
	cases := []struct {
		name  string
		setup func(e *env, api *fakeAPI)
		class string
	}{
		{"unreachable", func(e *env, a *fakeAPI) { a.err = errors.New("dial tcp: i/o timeout") }, showback.StatusUnreachable},
		{"unauthorized", func(e *env, a *fakeAPI) { a.err = apierrors.NewUnauthorized("expired") }, showback.StatusUnauthorized},
		{"forbidden pods", func(e *env, a *fakeAPI) {
			a.err = apierrors.NewForbidden(schema.GroupResource{Resource: "pods"}, "", errors.New("no"))
		}, showback.StatusForbiddenKind},
		{"forbidden declared kind", func(e *env, a *fakeAPI) {
			e.parent.defs = []MeterDefinition{{Name: "d", Metric: "m", Unit: "u", Group: "g", Kind: "K", Quantity: Quantity{Value: 1}}}
			a.errKind["g/K"] = apierrors.NewForbidden(schema.GroupResource{Group: "g", Resource: "ks"}, "", errors.New("no"))
		}, showback.StatusForbiddenKind},
		{"no credential", func(e *env, a *fakeAPI) { delete(e.parent.secrets, "tenant-alice/uid-1-reader") }, showback.StatusMissingAccess},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			api := e.addChild("uid-1", "alice")
			c.setup(e, api)
			e.r.Step(ctxBG)
			e.r.Wait()
			for _, feed := range []string{"compute", "external"} {
				if got := e.sink.heartbeats(feed, c.class); len(got) != 1 {
					t.Errorf("%s: want one %s heartbeat, got %+v", feed, c.class, e.sink.hbs)
				}
				if got := e.sink.heartbeats(feed, "ok"); len(got) != 0 {
					t.Errorf("%s: ok heartbeat after a failed snapshot", feed)
				}
			}
			if len(e.sink.revs) != 0 || len(e.sink.observed) != 0 {
				t.Errorf("rows posted from an incomplete snapshot: %+v %+v", e.sink.revs, e.sink.observed)
			}
		})
	}
}

func TestUnauthorizedReReadsTheSecretOnceBeforeGivingUp(t *testing.T) {
	e := newEnv(t)
	stale := e.addChild("uid-1", "alice")
	stale.err = apierrors.NewUnauthorized("rotated")
	// The first read of the Secret returns the old credential; by the second it was rotated.
	e.open.apis["kubeconfig-new"] = &fakeAPI{objs: stale.objs, notServed: map[string]bool{}, errKind: map[string]error{}}
	e.parent.secrets["tenant-alice/uid-1-reader"] = []byte("kubeconfig-uid-1")
	rot := &rotatingParent{fakeParent: e.parent, after: 1, next: []byte("kubeconfig-new")}
	e.r.Parent = rot
	e.r.Step(ctxBG)
	e.r.Wait()
	if len(e.sink.heartbeats("compute", "ok")) != 1 || len(e.sink.heartbeats("compute", "unauthorized")) != 0 {
		t.Errorf("a rotated credential must be re-read once: %+v", e.sink.hbs)
	}
}

func TestNeverObservedThenOK(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.r.Step(ctxBG)
	e.r.Wait()
	for _, feed := range []string{"compute", "external"} {
		if len(e.sink.heartbeats(feed, "never_observed")) != 1 || len(e.sink.heartbeats(feed, "ok")) != 1 {
			t.Errorf("%s: %+v", feed, e.sink.hbs)
		}
	}
	e.minute()
	if len(e.sink.heartbeats("compute", "never_observed")) != 1 {
		t.Error("never_observed must be posted once, when the child first appears")
	}
}

func TestCompositionWithoutChildAccessIsReportedNoCredential(t *testing.T) {
	e := newEnv(t)
	e.parent.children = []Child{{UID: "u", Name: "sk", Namespace: "tenant-bob", Tenant: "bob", APIVersion: "composition.krateo.io/v1", Kind: "SelfserviceKrateo"}}
	e.r.Step(ctxBG)
	e.r.Wait()
	for _, feed := range []string{"compute", "external"} {
		if len(e.sink.heartbeats(feed, "no_credential")) != 1 {
			t.Errorf("%s: %+v", feed, e.sink.hbs)
		}
	}
}

func TestExternalLedgerPollAndDiff(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}}
	e.parent.defs = []MeterDefinition{
		{Name: "a-repo", Metric: "git.repository", Unit: "repository", Group: "git.example", Kind: "Repo", Quantity: Quantity{Value: 1},
			HasClass: true, ClassDefault: "private", ClassFrom: []ClassFrom{{Path: "spec.visibility"}}},
		{Name: "b-private-only", Metric: "git.private", Unit: "repository", Group: "git.example", Kind: "Repo", Quantity: Quantity{Value: 1},
			Where: []Where{{Path: "spec.visibility", Equals: "private"}}},
	}
	api.comps = []unstructured.Unstructured{composition("WebApp", "shop", "comp-shop", "v1-0-0")}
	api.objs["git.example/Repo"] = []unstructured.Unstructured{
		managed("git.example", "Repo", "r1", "uid-r1", "comp-shop", map[string]any{"visibility": "public"}),
		managed("git.example", "Repo", "r2", "uid-r2", "", map[string]any{"visibility": "private"}),
	}
	e.r.Step(ctxBG)
	e.r.Wait()

	byKey := map[string]showback.ResourceRevision{}
	for _, r := range e.sink.revs {
		byKey[r.ResourceID+"|"+r.Metric] = r
	}
	// compositions: the child's own composition and the parent composition
	if r, ok := byKey["comp-shop|"]; !ok || r.Type != showback.TypeComposition || r.Blueprint != "web-app" || r.BlueprintVersion != "v1-0-0" || r.CompositionID != "comp-shop" {
		t.Errorf("composition row %+v", r)
	}
	if r, ok := byKey["uid-1|"]; !ok || r.Blueprint != "selfservice-krateo" || r.Type != showback.TypeComposition {
		t.Errorf("parent composition row %+v", r)
	}
	r1 := byKey["uid-r1|git.repository"]
	if r1.Type != showback.TypeManagedResource || r1.CompositionID != "comp-shop" || r1.Blueprint != "web-app" || r1.Attributes["class"] != "public" || r1.Quantity != 1 || r1.Unit != "repository" {
		t.Errorf("r1 %+v", r1)
	}
	if !r1.StartedAt.Equal(t0.Add(-time.Hour)) || !r1.RevisionStart.Equal(t0) || r1.EndedAt != nil {
		t.Errorf("r1 times: started %v revision %v (new objects start at max(creation, window floor of now))", r1.StartedAt, r1.RevisionStart)
	}
	r2 := byKey["uid-r2|git.repository"]
	if r2.CompositionID != "" || r2.Blueprint != BlueprintUnattributed || r2.Attributes["class"] != "private" {
		t.Errorf("unowned object %+v", r2)
	}
	if _, ok := byKey["uid-r1|git.private"]; ok {
		t.Error("where filter ignored")
	}
	if _, ok := byKey["uid-r2|git.private"]; !ok {
		t.Error("where match missing")
	}
	// observed: ALL objects of the kind, before filters; one row per metric
	counts := map[string]float64{}
	for _, o := range e.sink.observed {
		if o.Feed == showback.FeedExternal {
			counts[o.Metric] = o.Quantity
		}
	}
	if counts["git.repository"] != 2 || counts["git.private"] != 2 {
		t.Errorf("observed %v", counts)
	}

	// Showback now holds those rows open. Next poll: r1 changes class, r2 vanishes, r3 is deleting.
	e.sink.mu.Lock()
	e.sink.open["alice"] = append([]showback.ResourceRevision(nil), e.sink.revs...)
	e.sink.revs = nil
	e.sink.mu.Unlock()
	dt := t0.Add(2 * time.Minute)
	r3 := managed("git.example", "Repo", "r3", "uid-r3", "", map[string]any{"visibility": "private"})
	r3.SetDeletionTimestamp(&metav1.Time{Time: dt})
	api.objs["git.example/Repo"] = []unstructured.Unstructured{
		managed("git.example", "Repo", "r1", "uid-r1", "comp-shop", map[string]any{"visibility": "private"}),
		r3,
	}
	e.minute()
	post := map[string]showback.ResourceRevision{}
	for _, r := range e.sink.revs {
		post[r.ResourceID+"|"+r.Metric+fmt.Sprint(r.EndedAt != nil)] = r
	}
	if r := post["uid-r1|git.repositoryfalse"]; r.Attributes["class"] != "private" || !r.StartedAt.Equal(t0.Add(-time.Hour)) || !r.RevisionStart.Equal(e.now) {
		t.Errorf("class change must be a new revision starting now: %+v", r)
	}
	if r := post["uid-r2|git.repositorytrue"]; r.EndedAt == nil || !r.EndedAt.Equal(e.now) || !r.EndedEstimated {
		t.Errorf("a vanished object ends at the first poll that misses it, estimated: %+v", r)
	}
	for k := range post {
		if k == "uid-r3|git.repositoryfalse" || k == "uid-r3|git.repositorytrue" {
			t.Errorf("an object that is already deleting must not open a row: %s", k)
		}
	}
}

func TestDeletionTimestampEndsTheRowExactly(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	e.parent.defs = []MeterDefinition{{Name: "a", Metric: "m", Unit: "u", Group: "g", Kind: "K", Quantity: Quantity{Value: 1}}}
	dt := t0.Add(-30 * time.Second)
	o := managed("g", "K", "o", "uid-o", "", nil)
	o.SetDeletionTimestamp(&metav1.Time{Time: dt})
	api.objs["g/K"] = []unstructured.Unstructured{o}
	e.sink.open["alice"] = []showback.ResourceRevision{{Tenant: "alice", ResourceID: "uid-o", Metric: "m", Type: showback.TypeManagedResource, StartedAt: t0.Add(-time.Hour), RevisionStart: t0.Add(-time.Hour), Quantity: 1, Unit: "u"}}
	e.r.Step(ctxBG)
	e.r.Wait()
	for _, r := range e.sink.revs {
		if r.ResourceID == "uid-o" {
			if r.EndedAt == nil || !r.EndedAt.Equal(dt) || r.EndedEstimated {
				t.Errorf("%+v", r)
			}
			return
		}
	}
	t.Error("the row was not ended")
}

func TestShowbackOpenReadFailureKeepsTheExternalHeartbeatBack(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.sink.failOpen = errors.New("showback down")
	e.r.Step(ctxBG)
	e.r.Wait()
	if len(e.sink.heartbeats("external", "ok")) != 0 {
		t.Error("external ok without having diffed the ledger")
	}
	if len(e.sink.heartbeats("compute", "ok")) != 1 {
		t.Error("the compute heartbeat does not depend on the ledger")
	}
}

func TestRemovedChildEndsItsOpenRows(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.sink.open["alice"] = []showback.ResourceRevision{{Tenant: "alice", ResourceID: "uid-x", Metric: "m", Type: showback.TypeManagedResource, StartedAt: t0.Add(-time.Hour), RevisionStart: t0.Add(-time.Hour)}}
	e.r.Step(ctxBG)
	e.r.Wait()
	e.sink.revs = nil
	e.parent.children = nil
	e.minute() // one listing without the child is not yet a removal
	if len(e.r.states) != 1 {
		t.Fatal("a child missing from one listing was removed at once")
	}
	e.sink.revs = nil
	e.minute() // the second one confirms it
	if len(e.sink.revs) != 1 || e.sink.revs[0].EndedAt == nil || !e.sink.revs[0].EndedEstimated {
		t.Errorf("%+v", e.sink.revs)
	}
}

func TestParentListFailureNeverRemovesAChild(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.sink.open["alice"] = []showback.ResourceRevision{{Tenant: "alice", ResourceID: "uid-x", Metric: "m", Type: showback.TypeManagedResource, StartedAt: t0.Add(-time.Hour), RevisionStart: t0.Add(-time.Hour)}}
	e.r.Step(ctxBG)
	e.r.Wait()
	e.sink.revs = nil
	e.parent.childErr = errors.New("apiserver blip")
	e.parent.children = nil
	e.sink.mu.Lock()
	e.sink.open = map[string][]showback.ResourceRevision{} // nothing for the normal diff to end
	e.sink.mu.Unlock()
	e.minute()
	if len(e.r.states) != 1 {
		t.Error("a failed parent read dropped the child")
	}
	for _, r := range e.sink.revs {
		if r.EndedAt != nil {
			t.Errorf("a failed parent read ended rows: %+v", r)
		}
	}
}

func TestTransientShowbackFailureKeepsTheWindowForTheNextPoll(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	api.pods = []corev1.Pod{pod("apps", "p", nil, "1", "1Gi", t0.Add(-time.Hour))}
	e.sink.failUsage = errors.New("showback unreachable")
	runWindow(e)
	if len(e.sink.usage) != 0 {
		t.Fatal("posted despite the failure")
	}
	e.sink.failUsage = nil
	e.minute()
	if len(usageBy(e, MetricCPU)) == 0 {
		t.Error("the window was lost instead of retried")
	}
}

func TestConcurrencyIsCapped(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.Concurrency = 2
	var apis []*fakeAPI
	for i := 0; i < 6; i++ {
		a := e.addChild(fmt.Sprintf("uid-%d", i), fmt.Sprintf("t%d", i))
		a.delay = 30 * time.Millisecond
		apis = append(apis, a)
	}
	for i := 0; i < 5; i++ {
		e.r.Step(ctxBG)
		time.Sleep(60 * time.Millisecond)
	}
	e.r.Wait()
	for _, a := range apis {
		if a.calls == 0 {
			t.Errorf("a child was starved")
		}
	}
	if g := globalMax.Load(); g > 2 {
		t.Errorf("%d snapshots ran at once, the cap is 2", g)
	}
}

func TestPollsAreSpacedByThePollIntervalPlusJitter(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	e.r.Cfg.Jitter = 20 * time.Second
	e.r.Rand = func() float64 { return 0.5 } // +10 s
	e.r.Step(ctxBG)
	e.now = e.now.Add(11 * time.Second) // the first poll is spread by jitter too
	e.r.Step(ctxBG)
	e.r.Wait()
	first := api.calls
	if first == 0 {
		t.Fatal("never polled")
	}
	e.now = e.now.Add(65 * time.Second) // before poll + jitter (70 s)
	e.r.Step(ctxBG)
	e.r.Wait()
	if api.calls != first {
		t.Error("polled again before the poll interval plus jitter")
	}
	e.now = e.now.Add(10 * time.Second)
	e.r.Step(ctxBG)
	e.r.Wait()
	if api.calls == first {
		t.Error("did not poll when due")
	}
}

// A successful listing posts the set of live tenants: sorted, one entry per tenant, and a deleted child is gone from the next roster.
func TestRosterListsTheLiveTenants(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-2", "bob")
	e.addChild("uid-1", "alice")
	e.addChild("uid-3", "alice") // a second composition of the same tenant
	e.r.Step(ctxBG)
	e.r.Wait()
	if n := len(e.sink.rosters); n != 1 {
		t.Fatalf("%d rosters", n)
	}
	if got := e.sink.rosters[0]; strings.Join(got.Tenants, ",") != "alice,bob" || got.ObservedAt.IsZero() {
		t.Errorf("%+v", got)
	}
	// bob's child is deleted: the next roster no longer lists him.
	e.parent.mu.Lock()
	var keep []Child
	for _, c := range e.parent.children {
		if c.Tenant != "bob" {
			keep = append(keep, c)
		}
	}
	e.parent.children = keep
	e.parent.mu.Unlock()
	e.minute()
	if first := e.sink.rosters[len(e.sink.rosters)-1]; strings.Join(first.Tenants, ",") != "alice,bob" {
		t.Errorf("a child missing from one listing left the roster at once: %+v", first)
	}
	e.minute() // the second listing confirms it
	last := e.sink.rosters[len(e.sink.rosters)-1]
	if strings.Join(last.Tenants, ",") != "alice" {
		t.Errorf("%+v", last)
	}
	// No child left: a complete listing of nothing is an empty roster, never a missing one.
	e.parent.mu.Lock()
	e.parent.children = nil
	e.parent.mu.Unlock()
	e.minute()
	e.minute()
	last = e.sink.rosters[len(e.sink.rosters)-1]
	if last.Tenants == nil || len(last.Tenants) != 0 {
		t.Errorf("%+v", last)
	}
}

// A failed listing posts no roster: a transient API error can never retire a live tenant.
func TestFailedListingPostsNoRoster(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.r.Step(ctxBG)
	e.r.Wait()
	before := len(e.sink.rosters)
	if before != 1 {
		t.Fatalf("%d rosters before the failure", before)
	}
	e.parent.childErr = errors.New("apiserver blip")
	e.parent.children = nil // what a broken listing would have shown
	e.minute()
	e.minute()
	if n := len(e.sink.rosters); n != before {
		t.Errorf("a failed listing posted a roster: %+v", e.sink.rosters[before:])
	}
}

// End to end through the real KubeParent: kind not served posts no roster (and keeps the known child); served with zero items posts an
// empty roster.
func TestRosterKindNotServedPostsNothingServedEmptyPostsEmpty(t *testing.T) {
	e := newEnv(t)
	cs := kubefake.NewSimpleClientset()
	md := map[schema.GroupVersionResource]string{MeterDefinitionGVR: "MeterDefinitionList"}
	notServed := &KubeParent{CS: cs, Dyn: dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), md), Disc: cs.Discovery()}
	e.r.Parent = notServed
	e.r.Step(ctxBG)
	e.r.Wait()
	if len(e.sink.rosters) != 0 {
		t.Fatalf("kind not served posted a roster: %+v", e.sink.rosters)
	}
	cs2 := kubefake.NewSimpleClientset()
	fakeDisc(cs2, &metav1.APIResourceList{GroupVersion: "composition.krateo.io/v0-3-0", APIResources: []metav1.APIResource{{Name: "selfservicekrateos", Kind: "SelfserviceKrateo", Namespaced: true, Verbs: []string{"list"}}}})
	g := schema.GroupVersionResource{Group: CompositionGroup, Version: "v0-3-0", Resource: "selfservicekrateos"}
	e.r.Parent = &KubeParent{CS: cs2, Dyn: dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{g: "SelfserviceKrateoList", MeterDefinitionGVR: "MeterDefinitionList"}), Disc: cs2.Discovery()}
	e.minute()
	if len(e.sink.rosters) != 1 || e.sink.rosters[0].Tenants == nil || len(e.sink.rosters[0].Tenants) != 0 {
		t.Fatalf("%+v", e.sink.rosters)
	}
}

// A stopped reader must not take the window in progress with it (SIGTERM during a rollout).
func TestFlushAllPostsTheWindowInProgress(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	api.pods = []corev1.Pod{pod("apps", "p", nil, "1", "1Gi", t0.Add(-time.Hour))}
	e.r.Step(ctxBG)
	e.r.Wait()
	for i := 0; i < 3; i++ {
		e.minute()
	}
	open := func() bool {
		for k := range usageBy(e, MetricCPU) {
			if strings.HasSuffix(k, "|10:00") {
				return true
			}
		}
		return false
	}
	if open() {
		t.Fatal("the window has not ended: nothing may be due")
	}
	e.r.FlushAll(ctxBG)
	if !open() {
		t.Fatal("the window in progress was not posted on stop")
	}
	n := len(e.sink.usage)
	e.r.FlushAll(ctxBG)
	if len(e.sink.usage) != n {
		t.Fatal("a second flush posted again")
	}
}
