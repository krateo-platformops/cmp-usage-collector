package childreader

import (
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

var tagKeys = []string{"environment", "cost-center", "owner"}

func labelled(kind, name, uid string, labels map[string]string) unstructured.Unstructured {
	c := composition(kind, name, uid, "v1-0-0")
	c.SetLabels(labels)
	return c
}

func setLabels(api *fakeAPI, uid string, labels map[string]string) {
	api.mu.Lock()
	defer api.mu.Unlock()
	for i := range api.comps {
		if string(api.comps[i].GetUID()) == uid {
			api.comps[i].SetLabels(labels)
		}
	}
}

// cpuRows are the posted cpu usage records of one window start, by composition id ("" = no composition).
func cpuRows(e *env, window string) map[string]showback.UsageRecord {
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	out := map[string]showback.UsageRecord{}
	for _, u := range e.sink.usage {
		if u.Metric == MetricCPU && u.WindowStart.Format("15:04") == window {
			out[u.CompositionID] = u
		}
	}
	return out
}

func tagFixture(e *env) *fakeAPI {
	api := e.addChild("uid-parent", "alice")
	e.parent.children[0].Labels = map[string]string{"environment": "dev", "owner": "platform", "unrelated": "x"}
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}}
	api.comps = []unstructured.Unstructured{
		labelled("WebApp", "shop", "comp-shop", map[string]string{"environment": "prod", "cost-center": "cc-1", "unrelated": "x"}),
		labelled("WebApp", "blog", "comp-blog", map[string]string{"environment": "dev", "owner": "ann"}),
		labelled("WebApp", "bare", "comp-bare", nil),
	}
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{
		// The pod's own labels are not the composition's: a tenant labelling a pod moves nothing.
		pod("apps", "shop-a", map[string]string{CompositionIDLabel: "comp-shop", "environment": "pod-says-test"}, "1", "1Gi", old),
		pod("apps", "shop-b", map[string]string{CompositionIDLabel: "comp-shop"}, "1", "1Gi", old),
		pod("apps", "blog-a", map[string]string{CompositionIDLabel: "comp-blog"}, "500m", "1Gi", old),
		pod("apps", "bare-a", map[string]string{CompositionIDLabel: "comp-bare"}, "250m", "1Gi", old),
		pod("krateo-system", "portal", nil, "250m", "512Mi", old),
		pod("apps", "loose", nil, "100m", "256Mi", old),
	}
	return api
}

// The tags of a row are the configured labels of the COMPOSITION it belongs to: a label the composition lacks is left out (nothing is invented),
// no other label is copied, the pod's own labels are ignored, and a row of no composition has none.
func TestRowsCarryTheConfiguredLabelsOfTheirComposition(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys = tagKeys
	tagFixture(e)
	runWindow(e)

	rows := cpuRows(e, "10:00")
	shop := rows["comp-shop"].Tags
	if shop["environment"] != "prod" || shop["cost-center"] != "cc-1" || shop["basis"] != BasisRequests || shop["composition_id"] != "comp-shop" {
		t.Errorf("shop tags %v", shop)
	}
	if _, has := shop["owner"]; has {
		t.Errorf("owner invented for a composition without it: %v", shop)
	}
	if _, has := shop["unrelated"]; has {
		t.Errorf("a label that is not configured was copied: %v", shop)
	}
	if blog := rows["comp-blog"].Tags; blog["environment"] != "dev" || blog["owner"] != "ann" || len(blog) != 2+3 { // + basis, composition_id, blueprint_version
		t.Errorf("blog tags %v", blog)
	}
	for _, k := range tagKeys {
		if _, has := rows["comp-bare"].Tags[k]; has {
			t.Errorf("bare composition tagged %s: %v", k, rows["comp-bare"].Tags)
		}
	}
	// The child's own platform rows take the parent composition's labels.
	if p := rows["uid-parent"].Tags; p["environment"] != "dev" || p["owner"] != "platform" {
		t.Errorf("platform tags %v", p)
	}
	if u := rows[""]; len(u.Tags) != 1 || u.Tags["basis"] == "" {
		t.Errorf("unattributed row carries tags %v", u.Tags)
	}
}

// The most important property: tags only describe a row. They change neither a quantity, nor a record id, nor the number of rows, and for one
// key the rows with each value plus the rows without it add up to the total of the same windows without any tag.
func TestTagsNeverChangeWhatIsCountedAndEveryKeyPartitionsTheTotal(t *testing.T) {
	run := func(keys []string) []showback.UsageRecord {
		e := newEnv(t)
		e.r.Cfg.TagKeys = keys
		tagFixture(e)
		runWindow(e)
		e.sink.mu.Lock()
		defer e.sink.mu.Unlock()
		return append([]showback.UsageRecord(nil), e.sink.usage...)
	}
	plain, tagged := run(nil), run(tagKeys)
	if len(plain) == 0 || len(plain) != len(tagged) {
		t.Fatalf("rows: %d without tags, %d with", len(plain), len(tagged))
	}
	byID := func(rs []showback.UsageRecord) map[string]showback.UsageRecord {
		m := map[string]showback.UsageRecord{}
		for _, r := range rs {
			if _, dup := m[r.RecordID]; dup {
				t.Fatalf("record id %s posted twice in one run", r.RecordID)
			}
			m[r.RecordID] = r
		}
		return m
	}
	p, g := byID(plain), byID(tagged)
	for id, r := range p {
		w, ok := g[id]
		if !ok {
			t.Fatalf("record id %s (%s %s) lost when tags are on", id, r.CompositionID, r.Metric)
		}
		if w.Quantity != r.Quantity || w.Metric != r.Metric || w.ResourceID != r.ResourceID {
			t.Errorf("tags changed a row: %+v vs %+v", r, w)
		}
	}
	for _, key := range append([]string{"basis"}, tagKeys...) {
		for _, metric := range []string{MetricCPU, MetricMemory, MetricPVC} {
			var total, byValue, untagged float64
			for _, r := range p {
				if r.Metric == metric {
					total += r.Quantity
				}
			}
			values := map[string]float64{}
			for _, r := range g {
				if r.Metric != metric {
					continue
				}
				if v, has := r.Tags[key]; has {
					values[v] += r.Quantity
					byValue += r.Quantity
				} else {
					untagged += r.Quantity
				}
			}
			if d := total - byValue - untagged; d > 1e-9 || d < -1e-9 {
				t.Errorf("key %s metric %s: values %v + untagged %v != total %v", key, metric, values, untagged, total)
			}
			if key == "environment" && metric == MetricCPU && (values["prod"] == 0 || values["dev"] == 0 || untagged == 0) {
				t.Errorf("the fixture must have prod, dev and untagged cpu: %v untagged %v", values, untagged)
			}
		}
	}
}

// A changed label counts from the window in which it was read; a window already posted is never touched (it is posted once, with the tags
// it had). A removed label leaves the key out of the next window.
func TestALabelChangeAppliesFromTheNextWindowEarlierRowsKeepTheirValue(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys = tagKeys
	api := tagFixture(e)
	runWindow(e) // posts the 10:00 window: environment=prod
	first := cpuRows(e, "10:00")["comp-shop"]
	if first.Tags["environment"] != "prod" {
		t.Fatalf("first window %v", first.Tags)
	}
	setLabels(api, "comp-shop", map[string]string{"environment": "test", "cost-center": "cc-1"})
	for i := 0; i < 5; i++ {
		e.minute()
	}
	second := cpuRows(e, "10:05")["comp-shop"]
	if second.Tags["environment"] != "test" || second.Tags["cost-center"] != "cc-1" {
		t.Errorf("second window %v", second.Tags)
	}
	if first.RecordID == second.RecordID {
		t.Error("two windows share a record id")
	}
	if again := cpuRows(e, "10:00")["comp-shop"]; again.Tags["environment"] != "prod" {
		t.Errorf("the posted first window changed: %v", again.Tags)
	}
	e.sink.mu.Lock()
	n := 0
	for _, u := range e.sink.usage {
		if u.Metric == MetricCPU && u.CompositionID == "comp-shop" && u.WindowStart.Format("15:04") == "10:00" {
			n++
		}
	}
	e.sink.mu.Unlock()
	if n != 1 {
		t.Errorf("the first window was posted %d times", n)
	}
	// The label is removed: the next window has no environment at all (not "", not the old value).
	setLabels(api, "comp-shop", map[string]string{"cost-center": "cc-1"})
	for i := 0; i < 5; i++ {
		e.minute()
	}
	third := cpuRows(e, "10:10")["comp-shop"]
	if _, has := third.Tags["environment"]; has || third.Tags["cost-center"] != "cc-1" {
		t.Errorf("third window %v", third.Tags)
	}
}

// A label changed AFTER a window ended does not reach that window, even when the window is only closed by the next poll.
func TestALabelChangedAfterTheWindowEndedDoesNotReachIt(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys = tagKeys
	e.r.Cfg.Grace = 3 * time.Minute // the window 10:00-10:05 is closed at 10:08:30, three polls after its end
	api := tagFixture(e)
	e.r.Step(ctxBG)
	e.r.Wait()
	for i := 0; i < 6; i++ { // 10:01:30 .. 10:06:30
		e.minute()
	}
	setLabels(api, "comp-shop", map[string]string{"environment": "late"}) // after the end (10:05)
	e.minute()
	e.minute()
	if got := cpuRows(e, "10:00")["comp-shop"].Tags["environment"]; got != "prod" {
		t.Errorf("a change made after the window ended reached it: %q", got)
	}
}

// A window kept for a retry is posted with the tags it was closed with, not the labels of the day it finally gets through.
func TestARetriedWindowKeepsItsTags(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys = tagKeys
	api := tagFixture(e)
	e.sink.failUsage = errors.New("showback unreachable")
	runWindow(e)
	if len(e.sink.usage) != 0 {
		t.Fatal("posted despite the failure")
	}
	setLabels(api, "comp-shop", map[string]string{"environment": "changed"})
	e.sink.failUsage = nil
	e.minute()
	if got := cpuRows(e, "10:00")["comp-shop"].Tags["environment"]; got != "prod" {
		t.Errorf("retried window carries %q, want the tag it was closed with (prod)", got)
	}
}

// The window in progress at shutdown is flushed with its tags too.
func TestFlushAllStampsTheWindowInProgress(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys = tagKeys
	tagFixture(e)
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute()
	e.r.FlushAll(ctxBG)
	if got := cpuRows(e, "10:00")["comp-shop"].Tags["environment"]; got != "prod" {
		t.Errorf("flushed window tags %q", got)
	}
}

// No key configured: not one tag is added, whatever the compositions carry.
func TestNoConfiguredKeyAddsNoTag(t *testing.T) {
	e := newEnv(t)
	tagFixture(e)
	runWindow(e)
	for id, r := range cpuRows(e, "10:00") {
		for k := range r.Tags {
			if k != "basis" && k != "composition_id" && k != "blueprint_version" && k != "registry" && k != "storage_class" {
				t.Errorf("%s: tag %s without a configured key", id, k)
			}
		}
	}
}

func TestParseTagKeysRefusesWhatCannotBeATag(t *testing.T) {
	ok, err := ParseTagKeys(" environment, cost-center ,,krateo.io/owner ")
	if err != nil || strings.Join(ok, "|") != "environment|cost-center|krateo.io/owner" {
		t.Fatalf("%v %v", ok, err)
	}
	if keys, err := ParseTagKeys(""); err != nil || len(keys) != 0 {
		t.Fatalf("empty: %v %v", keys, err)
	}
	var many []string
	for i := 0; i <= MaxTagKeys; i++ {
		many = append(many, "k"+strings.Repeat("x", i))
	}
	for name, in := range map[string]string{
		"longer than showback takes": "example.com/" + strings.Repeat("a", 60),
		"reserved basis":             "basis",
		"reserved composition":       "environment,composition_id",
		"reserved class":             "class",
		"twice":                      "environment,environment",
		"space in key":               "cost center",
		"control char":               "owner\x00",
		"empty name":                 "krateo.io/",
		"too long name":              strings.Repeat("a", 64),
		"too many":                   strings.Join(many, ","),
		"not a qualified name":       "-bad",
	} {
		if _, err := ParseTagKeys(in); err == nil {
			t.Errorf("%s: accepted %q", name, in)
		}
	}
	if k, err := ParseTagKeys(strings.Join(many[:MaxTagKeys], ",")); err != nil || len(k) != MaxTagKeys {
		t.Errorf("exactly the maximum was refused: %v", err)
	}
	if errs := validation.IsQualifiedName("x"); len(errs) != 0 {
		t.Fatal(errs)
	}
}

// A tenant can put anything a label may hold into its labels; whatever is not a plain tag value is left out of the row and counted.
func TestPickTagsBoundsTheValues(t *testing.T) {
	long := strings.Repeat("a", MaxTagValueLen+1)
	labels := map[string]string{
		"environment": "prod", "cost-center": long, "owner": "bad\x07value", "empty": "", "other": "x",
		"k3": string([]byte{0xff, 'a'}), "k4": strings.Repeat("b", MaxTagValueLen),
	}
	got, dropped := PickTags(labels, []string{"environment", "cost-center", "owner", "empty", "k3", "k4", "absent"})
	want := map[string]string{"environment": "prod", "k4": strings.Repeat("b", MaxTagValueLen)}
	if len(got) != len(want) || got["environment"] != "prod" || got["k4"] != want["k4"] {
		t.Errorf("tags %v", got)
	}
	if dropped["too_long"] != 1 || dropped["invalid"] != 2 || len(dropped) != 2 {
		t.Errorf("dropped %v (an empty or absent label is not a drop)", dropped)
	}
	if g, d := PickTags(nil, tagKeys); g != nil || d != nil {
		t.Errorf("nothing to pick: %v %v", g, d)
	}
	if ok, _ := TagValueOK("a.b_c-d"); !ok {
		t.Error("a plain label value refused")
	}
	var seen []string
	for _, v := range []string{"line\nbreak", "tab\tx", "del\x7f"} {
		if ok, _ := TagValueOK(v); ok {
			seen = append(seen, v)
		}
	}
	if len(seen) != 0 {
		t.Errorf("control characters accepted: %q", seen)
	}
}

func ledgerFixture(e *env) *fakeAPI {
	api := e.addChild("uid-1", "alice")
	e.parent.children[0].Labels = map[string]string{"environment": "dev"}
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}}
	e.parent.defs = []MeterDefinition{{Name: "a-repo", Metric: "git.repository", Unit: "repository", Group: "git.example", Kind: "Repo", Quantity: Quantity{Value: 1}}}
	api.comps = []unstructured.Unstructured{labelled("WebApp", "shop", "comp-shop", map[string]string{"environment": "prod", "cost-center": "cc-1", "x": "y"})}
	api.objs["git.example/Repo"] = []unstructured.Unstructured{
		managed("git.example", "Repo", "r1", "uid-r1", "comp-shop", map[string]any{}),
		managed("git.example", "Repo", "r2", "uid-r2", "", map[string]any{}),
	}
	return api
}

// holdOpen makes showback hold what the reader posted open, as the real one does, and returns what the next poll posts.
func (e *env) holdOpen(tenant string) {
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	open := map[string]showback.ResourceRevision{}
	for _, r := range e.sink.open[tenant] {
		open[r.Key()] = r
	}
	for _, r := range e.sink.revs {
		open[r.Key()] = r
	}
	e.sink.open[tenant] = nil
	for _, r := range open {
		if r.Open() {
			e.sink.open[tenant] = append(e.sink.open[tenant], r)
		}
	}
	e.sink.revs = nil
}

func revsByKey(e *env) map[string]showback.ResourceRevision {
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	m := map[string]showback.ResourceRevision{}
	for _, r := range e.sink.revs {
		m[r.ResourceID+"|"+r.Metric] = r
	}
	return m
}

// Off by default: a revision is byte-identical to what it was, whatever the compositions carry.
func TestLedgerRevisionsAreUntaggedUnlessAsked(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys = tagKeys
	ledgerFixture(e)
	e.r.Step(ctxBG)
	e.r.Wait()
	for k, r := range revsByKey(e) {
		if r.Tags != nil {
			t.Errorf("%s carries tags %v although TagResources is off", k, r.Tags)
		}
	}
}

// The composition's own revision and the revisions of its resources carry the composition's tags; a resource of no composition carries none.
func TestLedgerRevisionsCarryTheTagsOfTheirComposition(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys, e.r.Cfg.TagResources = tagKeys, true
	ledgerFixture(e)
	e.r.Step(ctxBG)
	e.r.Wait()
	revs := revsByKey(e)
	want := map[string]string{"environment": "prod", "cost-center": "cc-1"}
	for _, k := range []string{"comp-shop|", "uid-r1|git.repository"} {
		got := revs[k].Tags
		if len(got) != 2 || got["environment"] != want["environment"] || got["cost-center"] != want["cost-center"] {
			t.Errorf("%s tags %v, want %v", k, got, want)
		}
	}
	if got := revs["uid-1|"].Tags; len(got) != 1 || got["environment"] != "dev" {
		t.Errorf("parent composition tags %v", got)
	}
	if got := revs["uid-r2|git.repository"].Tags; got != nil {
		t.Errorf("a resource of no composition carries %v", got)
	}
}

// A tag change alone is one new revision of the resources of that composition (same quantity, same started_at, revision_start = now); an unchanged
// tag set posts nothing; removing the label posts a revision without the key. Nothing else is touched.
func TestATagChangeIsOneNewRevisionAndNothingElse(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.TagKeys, e.r.Cfg.TagResources = tagKeys, true
	api := ledgerFixture(e)
	e.r.Step(ctxBG)
	e.r.Wait()
	first := revsByKey(e)
	e.holdOpen("alice")

	e.minute() // nothing changed
	if got := revsByKey(e); len(got) != 0 {
		t.Fatalf("an unchanged tag set posted %d revisions", len(got))
	}

	setLabels(api, "comp-shop", map[string]string{"environment": "test", "cost-center": "cc-1"})
	e.minute()
	got := revsByKey(e)
	if len(got) != 2 { // the composition and its resource; not the other resource, not the parent
		t.Fatalf("a tag change posted %v", keys(got))
	}
	for _, k := range []string{"comp-shop|", "uid-r1|git.repository"} {
		r, old := got[k], first[k]
		if r.Tags["environment"] != "test" || r.Tags["cost-center"] != "cc-1" || r.Quantity != old.Quantity || r.Unit != old.Unit ||
			!r.StartedAt.Equal(old.StartedAt) || !r.RevisionStart.Equal(e.now) || r.EndedAt != nil || r.CompositionID != old.CompositionID {
			t.Errorf("%s: %+v (before %+v)", k, r, old)
		}
	}
	e.holdOpen("alice")

	setLabels(api, "comp-shop", map[string]string{"cost-center": "cc-1"})
	e.minute()
	got = revsByKey(e)
	if r := got["uid-r1|git.repository"]; len(got) != 2 || len(r.Tags) != 1 || r.Tags["cost-center"] != "cc-1" {
		t.Errorf("removed label: %v", got)
	}
	e.holdOpen("alice")

	// A label ADDED (the open row lacks the key) is a new revision too.
	setLabels(api, "comp-shop", map[string]string{"cost-center": "cc-1", "environment": "prod"})
	e.minute()
	got = revsByKey(e)
	if r := got["uid-r1|git.repository"]; len(got) != 2 || r.Tags["environment"] != "prod" {
		t.Errorf("added label: %v", got)
	}
}
