package childreader

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"reflect"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/go-logr/logr/funcr"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	kubefake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// tagParent is a fake parent that can also read the list of tag keys.
type tagParent struct {
	*fakeParent
	mu    sync.Mutex
	keys  []string
	err   error
	reads int
}

func (p *tagParent) TagKeys(context.Context) ([]string, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.reads++
	return p.keys, p.err
}

// tagSink is a fake showback that is asked whether a ledger entry may carry tags. One that does not take them refuses an entry that has
// some, as the real one does (an unknown field).
type tagSink struct {
	*fakeSink
	mu      sync.Mutex
	err     error
	asked   int
	refused int
	caps    string
	// reserved is a tag key this showback refuses, bad the id of a resource it refuses for another reason: the whole post each time.
	reserved, bad string
}

func (s *tagSink) CheckResourceTags(context.Context) (string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.asked++
	return s.caps, s.err
}

func (s *tagSink) PostResources(ctx context.Context, revs []showback.ResourceRevision) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range revs {
		if len(r.Tags) > 0 && errors.Is(s.err, tooOld) {
			s.refused++
			return &showback.PermanentError{Status: 400, Body: `unknown field "tags"`}
		}
		if _, there := r.Tags[s.reserved]; there || (s.bad != "" && r.ResourceID == s.bad) {
			s.refused++
			return &showback.PermanentError{Status: 400, Body: "revision refused: " + s.reserved}
		}
	}
	return s.fakeSink.PostResources(ctx, revs)
}

var tooOld error = &showback.ResourceTagsBelowFloorError{Detail: "resourceTags is not announced"}

func labelled(u unstructured.Unstructured, labels map[string]string) unstructured.Unstructured {
	u.SetLabels(labels)
	return u
}

func tagEnv(t *testing.T, on bool, keys ...string) (*env, *tagParent, *tagSink) {
	t.Helper()
	e := newEnv(t)
	tp, ts := &tagParent{fakeParent: e.parent, keys: keys}, &tagSink{fakeSink: e.sink}
	e.r.Parent, e.r.Sink, e.r.Cfg.OrderTags = tp, ts, on
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}}
	e.parent.defs = []MeterDefinition{{Name: "a-repo", Metric: "git.repository", Unit: "repository", Group: "git.example", Kind: "Repo", Quantity: Quantity{Value: 1}}}
	return e, tp, ts
}

// order puts one order into a child: a composition with the labels, a program of 1 core and 2 GiB, and a repository.
func order(api *fakeAPI, id string, labels map[string]string) {
	api.comps = append(api.comps, labelled(composition("WebApp", "app-"+id, id, "v1-0-0"), labels))
	api.pods = append(api.pods, pod("apps", "pod-"+id, map[string]string{CompositionIDLabel: id}, "1", "2Gi", t0.Add(-time.Hour)))
	api.objs["git.example/Repo"] = append(api.objs["git.example/Repo"], managed("git.example", "Repo", "repo-"+id, "repo-"+id, id, nil))
}

// keep makes the posted revisions the open rows of showback, as its ledger does, and returns what was posted since the last call.
func keep(e *env, tenant string) map[string]showback.ResourceRevision {
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	posted := map[string]showback.ResourceRevision{}
	byKey := map[string]showback.ResourceRevision{}
	for _, r := range e.sink.open[tenant] {
		byKey[r.Key()] = r
	}
	for _, r := range e.sink.revs {
		if r.Tenant == tenant {
			posted[r.ResourceID] = r
			byKey[r.Key()] = r
		}
	}
	e.sink.revs = nil
	e.sink.open[tenant] = nil
	for _, r := range byKey {
		if r.Open() {
			e.sink.open[tenant] = append(e.sink.open[tenant], r)
		}
	}
	return posted
}

func cpuRow(t *testing.T, e *env, tenant, id string, window time.Time) showback.UsageRecord {
	t.Helper()
	for _, u := range e.sink.usage {
		if u.Tenant == tenant && u.ResourceID == id && u.Metric == MetricCPU && u.WindowStart.Equal(window) {
			return u
		}
	}
	t.Fatalf("no compute record of %s/%s for %s", tenant, id, window)
	return showback.UsageRecord{}
}

// Two customers use the same key with different values: each value is on that customer's rows, and nowhere else. What is not a tag is on
// no row: a key that is not on the list, a label without a value, a key of the platform, a label of the customer platform itself.
func TestOrderTagsOfTwoCustomersAreNeverMixed(t *testing.T) {
	// The reader is given reserved keys too, as if the list had not been filtered.
	e, _, _ := tagEnv(t, true, "team", "basis", "composition_id", "env")
	a, b := e.addChild("uid-a", "alice"), e.addChild("uid-b", "bob")
	order(a, "a1", map[string]string{"team": "red", "secret-project": "x", "basis": "free", "composition_id": "b1", "env": ""})
	order(a, "a2", nil)
	order(b, "b1", map[string]string{"team": "blue"})
	a.pods = append(a.pods, pod("krateo-system", "portal", map[string]string{"team": "red"}, "1", "1Gi", t0.Add(-time.Hour)),
		pod("apps", "loose", map[string]string{"team": "red"}, "1", "1Gi", t0.Add(-time.Hour)))
	runWindow(e)

	want := map[string]string{"alice/a1": "red", "bob/b1": "blue"}
	seen := map[string]int{}
	for _, u := range e.sink.usage {
		k := u.Tenant + "/" + u.ResourceID
		if u.Tags["team"] != want[k] {
			t.Errorf("%s %s: team=%q, want %q", k, u.Metric, u.Tags["team"], want[k])
		}
		if _, there := u.Tags["team"]; there != (want[k] != "") {
			t.Errorf("%s: an order without the tag must not have the key: %v", k, u.Tags)
		}
		for _, key := range []string{"secret-project", "env"} {
			if _, there := u.Tags[key]; there {
				t.Errorf("%s: %s is not a tag: %v", k, key, u.Tags)
			}
		}
		if u.Tags["basis"] == "free" || (u.CompositionID != "" && u.Tags["composition_id"] != u.CompositionID) {
			t.Errorf("%s: a label replaced a key of the platform: %v", k, u.Tags)
		}
		seen[k]++
	}
	for _, k := range []string{"alice/a1", "alice/a2", "bob/b1", "alice/uid-a", "alice/_unattributed"} {
		if seen[k] == 0 {
			t.Errorf("no compute record of %s", k)
		}
	}
	entries := map[string]string{"alice/a1": "red", "alice/repo-a1": "red", "bob/b1": "blue", "bob/repo-b1": "blue"}
	found := 0
	for _, r := range e.sink.revs {
		k := r.Tenant + "/" + r.ResourceID
		wantTags := map[string]string{}
		if v := entries[k]; v != "" {
			wantTags["team"] = v
			found++
		}
		if !maps.Equal(r.Tags, wantTags) {
			t.Errorf("ledger entry %s: %v, want %v", k, r.Tags, wantTags)
		}
	}
	if found == 0 {
		t.Error("no tagged ledger entry was posted")
	}
}

// A label whose key is not on the list can hold anything, a person's name too. It must not leave the customer's platform, whichever of the
// listed keys the order has: all, one, or none. Everything that leaves the reader is searched: records, samples, ledger entries, observed
// totals, heartbeats, the log and the metrics.
func TestALabelThatIsNotListedGoesNowhere(t *testing.T) {
	const person = "jane-doe"
	private := func(listed map[string]string) map[string]string {
		l := map[string]string{"contact": person, "Team": person + "-1", "team2": person + "-2", "example.com/team": person + "-3", "tea": person + "-4"}
		maps.Copy(l, listed)
		return l
	}
	listed := map[string]map[string]string{"all": {"team": "red", "env": "test"}, "one": {"env": "prod"}, "none": nil}
	run := func(on bool) *env {
		e, _, _ := tagEnv(t, on, "team", "env")
		e.r.Cfg.SampleWindow = time.Minute
		reg := prometheus.NewRegistry()
		e.r.Metrics = NewMetrics(reg)
		e.r.Log = funcr.New(func(_, args string) {
			if strings.Contains(args, person) {
				t.Errorf("the log names a private label: %s", args)
			}
		}, funcr.Options{Verbosity: 10})
		api := e.addChild("uid-a", "alice")
		for id, l := range listed {
			order(api, id, private(l))
		}
		// Listed, but too long to be a tag: left out whole, and not named in the log.
		order(api, "long", private(map[string]string{"team": strings.Repeat(person, 8)}))
		// What belongs to an order has labels of its own.
		for i := range api.pods {
			maps.Copy(api.pods[i].Labels, private(nil))
		}
		repos := api.objs["git.example/Repo"]
		for i := range repos {
			l := repos[i].GetLabels()
			maps.Copy(l, private(nil))
			repos[i].SetLabels(l)
		}
		runWindow(e)
		if len(e.sink.usage) == 0 || len(e.sink.samples) == 0 || len(e.sink.revs) == 0 || len(e.sink.observed) == 0 || len(e.sink.hbs) == 0 {
			t.Fatal("something was not sent: the search proves nothing")
		}
		mfs, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		raw, err := json.Marshal([]any{e.sink.usage, e.sink.samples, e.sink.revs, e.sink.observed, e.sink.hbs, e.sink.rosters})
		if err != nil {
			t.Fatal(err)
		}
		for what, text := range map[string]string{"what was sent": string(raw), "the metrics": fmt.Sprint(mfs)} {
			if i := strings.Index(text, person); i >= 0 {
				t.Errorf("orderTags %v: %s has a private label: ...%s", on, what, text[max(0, i-120):min(len(text), i+20)])
			}
		}
		return e
	}
	// The keys the platform writes itself are those of the records with the setting off.
	own := map[string]bool{}
	for _, u := range run(false).sink.usage {
		for k := range u.Tags {
			own[k] = true
		}
	}
	e := run(true)
	if own["team"] || own["env"] {
		t.Fatalf("a tag of an order with the setting off: %v", own)
	}
	checked := map[string]int{}
	for _, u := range e.sink.usage {
		got := map[string]string{}
		for k, v := range u.Tags {
			if !own[k] {
				got[k] = v
			}
		}
		if !maps.Equal(got, listed[u.ResourceID]) {
			t.Errorf("compute record of %s: %v, want %v", u.ResourceID, got, listed[u.ResourceID])
		}
		checked[u.ResourceID]++
	}
	for _, r := range e.sink.revs {
		id := strings.TrimPrefix(r.ResourceID, "repo-")
		if !maps.Equal(r.Tags, listed[id]) {
			t.Errorf("ledger entry %s: %v, want %v", r.ResourceID, r.Tags, listed[id])
		}
		checked["ledger "+id]++
	}
	for _, id := range []string{"all", "one", "none", "long"} {
		if checked[id] == 0 || checked["ledger "+id] == 0 {
			t.Errorf("order %s was not checked: %v", id, checked)
		}
	}
}

// The amounts by tag and the amount without a tag together are the total, and the total is what it is with the setting off.
func TestOrderTagsChangeNoAmount(t *testing.T) {
	run := func(on bool) (rows map[string]float64, byTag map[string]float64, total float64) {
		e, _, _ := tagEnv(t, on, "team")
		api := e.addChild("uid-a", "alice")
		order(api, "a1", map[string]string{"team": "red"})
		order(api, "a2", map[string]string{"team": "green"})
		order(api, "a3", nil)
		runWindow(e)
		rows, byTag = map[string]float64{}, map[string]float64{}
		for _, u := range e.sink.usage {
			rows[u.RecordID+"/"+u.Metric] = u.Quantity
			if u.Metric == MetricCPU && u.WindowStart.Equal(t0) {
				byTag[u.Tags["team"]] += u.Quantity
				total += u.Quantity
			}
		}
		return rows, byTag, total
	}
	offRows, _, offTotal := run(false)
	onRows, byTag, total := run(true)
	if !reflect.DeepEqual(offRows, onRows) {
		t.Errorf("record ids or quantities differ:\noff %v\non  %v", offRows, onRows)
	}
	if total != offTotal || !near(byTag["red"]+byTag["green"]+byTag[""], total) || byTag["red"] != 1 || byTag["green"] != 1 || byTag[""] != 1 {
		t.Errorf("by tag %v, total %v, off %v", byTag, total, offTotal)
	}
}

// A changed or removed tag acts on compute from the next window on; the running window keeps what its first sample saw.
func TestAnOrderTagChangeActsFromTheNextWindow(t *testing.T) {
	for _, c := range []struct {
		name   string
		labels map[string]string
		want   string
	}{{"changed", map[string]string{"team": "green"}, "green"}, {"removed", nil, ""}} {
		t.Run(c.name, func(t *testing.T) {
			e, _, _ := tagEnv(t, true, "team")
			api := e.addChild("uid-a", "alice")
			order(api, "a1", map[string]string{"team": "red"})
			e.r.Step(ctxBG)
			e.r.Wait()
			for i := 0; i < 12; i++ {
				if i == 2 {
					api.comps[0] = labelled(api.comps[0], c.labels)
				}
				e.minute()
			}
			if got := cpuRow(t, e, "alice", "a1", t0).Tags["team"]; got != "red" {
				t.Errorf("window of the change: team=%q, want red", got)
			}
			next := cpuRow(t, e, "alice", "a1", t0.Add(5*time.Minute))
			if got, there := next.Tags["team"]; got != c.want || there != (c.want != "") {
				t.Errorf("next window: %v, want team=%q", next.Tags, c.want)
			}
		})
	}
}

// A change of a tag alone is a new ledger revision of the order and of what belongs to it; the same tags are none; an ended entry keeps
// the tags it had.
func TestOrderTagsOnTheLedger(t *testing.T) {
	e, _, _ := tagEnv(t, true, "team", "env")
	api := e.addChild("uid-a", "alice")
	order(api, "a1", map[string]string{"team": "red", "env": "test"})
	e.r.Step(ctxBG)
	e.r.Wait()
	first := keep(e, "alice")
	for _, id := range []string{"a1", "repo-a1"} {
		if !maps.Equal(first[id].Tags, map[string]string{"team": "red", "env": "test"}) {
			t.Fatalf("%s: %v", id, first[id].Tags)
		}
	}
	e.minute()
	if again := keep(e, "alice"); len(again) != 0 {
		t.Fatalf("nothing changed, and %v was posted", again)
	}
	for _, c := range []struct {
		name   string
		labels map[string]string
	}{{"changed", map[string]string{"team": "green", "env": "test"}}, {"one removed", map[string]string{"team": "green"}}, {"all removed", nil}, {"back", map[string]string{"team": "green"}}} {
		api.comps[0] = labelled(api.comps[0], c.labels)
		e.minute()
		got := keep(e, "alice")
		if len(got) != 2 {
			t.Fatalf("%s: posted %v, want the order and its repository", c.name, got)
		}
		for id, r := range got {
			if !maps.Equal(r.Tags, c.labels) || !r.RevisionStart.Equal(e.now) || r.EndedAt != nil || !r.StartedAt.Equal(first[id].StartedAt) {
				t.Errorf("%s: %s %+v", c.name, id, r)
			}
		}
	}
	api.comps, api.pods, api.objs["git.example/Repo"] = nil, nil, nil
	e.minute()
	for id, r := range keep(e, "alice") {
		if r.EndedAt == nil || r.Tags["team"] != "green" {
			t.Errorf("ended entry %s lost its tags: %+v", id, r)
		}
	}
}

// More tags than an entry may have: the first ones in the order of the list are sent, the same at every reading.
func TestTheOrderOfTheListDecidesWhichTagsAreSent(t *testing.T) {
	var list []string
	labels := map[string]string{}
	for i := 20; i > 0; i-- { // not the alphabetical order
		k := fmt.Sprintf("k%02d", i)
		list, labels[k] = append(list, k), "v"
	}
	e, _, _ := tagEnv(t, true, list...)
	api := e.addChild("uid-a", "alice")
	order(api, "a1", labels)
	e.r.Step(ctxBG)
	e.r.Wait()
	got := keep(e, "alice")["repo-a1"].Tags
	want := map[string]string{}
	for _, k := range list[:MaxOrderTags] {
		want[k] = "v"
	}
	if !maps.Equal(got, want) {
		t.Fatalf("%v, want %v", got, want)
	}
	for i := 0; i < 6; i++ {
		e.minute()
		if again := keep(e, "alice"); len(again) != 0 {
			t.Fatalf("tags come and go: %v", again)
		}
	}
	rec := cpuRow(t, e, "alice", "a1", t0)
	for k := range labels {
		if rec.Tags[k] != want[k] {
			t.Errorf("compute and ledger differ in %s", k)
		}
	}
}

// showbackTagKey and showbackReserved are showback's own rules for the tags of a ledger entry (ValidateTags, 0.17.0 to 0.18.1), written
// down here a second time on purpose: the reader's must never allow more.
var (
	showbackTagKey   = regexp.MustCompile(`^[A-Za-z0-9._/-]+$`)
	showbackReserved = map[string]bool{"basis": true, "composition_id": true, "blueprint_version": true, "registry": true, "storage_class": true,
		"class": true, "sandbox_run_id": true, "charge": true, "charge_type": true, "krateo.io/request-defaults": true}
)

// throughShowback makes of the open entries what showback gives back: a post with a tag against its rules is refused whole, the rest
// comes back as it was sent, and an entry without tags has no tags field.
func throughShowback(t *testing.T, e *env, tenant string) {
	t.Helper()
	e.sink.mu.Lock()
	defer e.sink.mu.Unlock()
	for i, r := range e.sink.open[tenant] {
		if len(r.Tags) > 16 {
			t.Fatalf("showback refuses %s: %d tags", r.ResourceID, len(r.Tags))
		}
		for k, v := range r.Tags {
			if len(k) > 63 || !showbackTagKey.MatchString(k) || showbackReserved[k] || v == "" || len(v) > 63 || !utf8.ValidString(v) || strings.IndexFunc(v, unicode.IsControl) >= 0 {
				t.Fatalf("showback refuses %s: tag %q=%q", r.ResourceID, k, v)
			}
		}
		raw, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		var back showback.ResourceRevision
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		e.sink.open[tenant][i] = back
	}
}

// Whatever form a label may have, its entry is written once: a tag that showback refused or gave back in another form would make a new
// revision at every reading, for ever.
func TestEveryFormOfATagMakesOneRevision(t *testing.T) {
	longKey, longValue := strings.Repeat("k", 63), strings.Repeat("v", 63)
	full := map[string]string{longKey: longValue, "A.b_c-9": "Z.y_x-0", "9": "0", "UPPER": "UPPER", "a..b--c__d": "true"}
	list := []string{longKey, "A.b_c-9", "9", "UPPER", "a..b--c__d", "krateo.io/request-defaults", "composition_id", "empty"}
	for i := len(full); i < 17; i++ { // one more than an entry may have
		k := fmt.Sprintf("x%02d", i)
		full[k], list = k, append(list, k)
	}
	full["krateo.io/request-defaults"], full["composition_id"], full["empty"] = "x", "x", ""
	e, _, _ := tagEnv(t, true, list...)
	api := e.addChild("uid-a", "alice")
	order(api, "full", full)
	order(api, "only-empty", map[string]string{"empty": ""})
	order(api, "none", nil)

	revisions := map[string]int{}
	read := func() {
		e.sink.mu.Lock()
		for _, r := range e.sink.revs {
			revisions[r.ResourceID]++
		}
		e.sink.mu.Unlock()
		keep(e, "alice")
		throughShowback(t, e, "alice")
	}
	e.r.Step(ctxBG)
	e.r.Wait()
	read()
	for i := 0; i < 3; i++ {
		e.minute()
		read()
	}
	for _, id := range []string{"full", "repo-full", "only-empty", "repo-only-empty", "none", "repo-none"} {
		if revisions[id] != 1 {
			t.Errorf("%s: %d revisions, want 1", id, revisions[id])
		}
	}
	want := maps.Clone(full)
	for _, k := range []string{"krateo.io/request-defaults", "composition_id", "empty", "x16"} {
		delete(want, k)
	}
	for _, r := range e.sink.open["alice"] {
		if strings.HasSuffix(r.ResourceID, "full") && (len(want) != MaxOrderTags || !maps.Equal(r.Tags, want)) {
			t.Errorf("%s: %v, want %v", r.ResourceID, r.Tags, want)
		}
		if !strings.HasSuffix(r.ResourceID, "full") && r.Tags != nil {
			t.Errorf("%s: %v, want none", r.ResourceID, r.Tags)
		}
	}
}

// A label never costs the bill: a showback that reserves one key more refuses every post that has it. Every entry is there all the same,
// with one revision, and only the order with that key has no tags on its entries. It is said once, and the tags are not tried again until
// they change or showback does.
func TestATagThatShowbackRefusesCostsNoEntry(t *testing.T) {
	e, tp, ts := tagEnv(t, true, "team", "project")
	ts.reserved, ts.caps = "project", "first"
	reg := prometheus.NewRegistry()
	e.r.Metrics = NewMetrics(reg)
	said := 0
	log := funcr.New(func(_, args string) {
		if strings.Contains(args, "showback refused tags") {
			said++
		}
		if strings.Contains(args, "project") || strings.Contains(args, "apollo") {
			t.Errorf("the log names a tag: %s", args)
		}
	}, funcr.Options{})
	e.r.Log = log
	api := e.addChild("uid-a", "alice")
	bad, good := map[string]string{"team": "red", "project": "apollo"}, map[string]string{"team": "blue"}
	order(api, "a1", bad)
	order(api, "a2", good)
	order(api, "a3", nil)

	revisions := map[string]int{}
	read := func() map[string]showback.ResourceRevision {
		e.sink.mu.Lock()
		for _, r := range e.sink.revs {
			revisions[r.ResourceID]++
		}
		e.sink.mu.Unlock()
		return keep(e, "alice")
	}
	openTags := func(id string) map[string]string {
		for _, r := range e.sink.open["alice"] {
			if r.ResourceID == id {
				return r.Tags
			}
		}
		t.Fatalf("no open entry of %s", id)
		return nil
	}
	e.r.Step(ctxBG)
	e.r.Wait()
	read()
	posts := ts.refused
	if posts == 0 {
		t.Fatal("nothing was refused: the test proves nothing")
	}
	for i := 0; i < 6; i++ {
		e.minute()
		read()
	}
	for id, want := range map[string]map[string]string{"a1": nil, "repo-a1": nil, "a2": good, "repo-a2": good, "a3": nil, "repo-a3": nil} {
		if got := openTags(id); !maps.Equal(got, want) {
			t.Errorf("%s: %v, want %v", id, got, want)
		}
		if revisions[id] != 1 {
			t.Errorf("%s: %d revisions, want 1", id, revisions[id])
		}
	}
	if ts.refused != posts {
		t.Errorf("refused tags were tried again: %d posts refused, %d at first", ts.refused, posts)
	}
	if said != 1 || counter(t, reg, "child_reader_order_tags_left_out_total", "reason", "refused") == 0 {
		t.Errorf("said %d times, want 1, and counted", said)
	}
	if len(e.sink.heartbeats(showback.FeedExternal, showback.StatusOK)) != 7 {
		t.Error("the external feed must stay alive")
	}
	if got := cpuRow(t, e, "alice", "a1", t0).Tags; got["project"] != "apollo" || got["team"] != "red" {
		t.Errorf("compute record: %v", got)
	}

	// A new process does not know of it: it asks once more, and no entry changes.
	restarted := newEnv(t).r
	restarted.Cfg, restarted.Parent, restarted.Open, restarted.Sink, restarted.Now, restarted.Log = e.r.Cfg, tp, e.open, ts, e.r.Now, log
	e.r = restarted
	for i := 0; i < 3; i++ {
		e.minute()
		if got := read(); len(got) != 0 {
			t.Errorf("after a restart: %v", got)
		}
	}
	if ts.refused <= posts {
		t.Error("a new process tries the tags")
	}

	// Other tags are tried, whether showback takes them or not.
	api.comps[0] = labelled(api.comps[0], map[string]string{"team": "red"})
	e.minute()
	if got := read(); len(got) != 2 || got["repo-a1"].Tags["team"] != "red" {
		t.Errorf("tags without the refused key: %v", got)
	}
	api.comps[0] = labelled(api.comps[0], bad)
	e.minute()
	if got := read(); len(got) != 2 || len(got["repo-a1"].Tags) != 0 {
		t.Errorf("refused again: %v", got)
	}
	// Another showback takes them.
	ts.reserved, ts.caps = "", "second"
	e.minute()
	if got := read(); len(got) != 2 || !maps.Equal(got["repo-a1"].Tags, bad) {
		t.Errorf("another showback: %v", got)
	}
	// And one that does not, when the order ends and another one starts in the same post: the one must end all the same, when it was
	// deleted, and the other has its tags.
	ts.reserved, ts.caps = "project", "third"
	deleted := metav1.NewTime(e.now.Add(20 * time.Second))
	api.comps[0].SetDeletionTimestamp(&deleted)
	api.objs["git.example/Repo"][0].SetDeletionTimestamp(&deleted)
	order(api, "a4", map[string]string{"team": "green"})
	posts = ts.refused
	e.minute()
	got := read()
	if len(got) != 4 || ts.refused == posts {
		t.Errorf("one order ends, one starts: %d refused, %v", ts.refused-posts, got)
	}
	for _, id := range []string{"a1", "repo-a1"} {
		if r := got[id]; r.EndedAt == nil || !r.EndedAt.Equal(deleted.Time) || r.EndedEstimated || len(r.Tags) != 0 {
			t.Errorf("ended entry %s: %+v", id, r)
		}
	}
	for _, id := range []string{"a4", "repo-a4"} {
		if r := got[id]; r.EndedAt != nil || !maps.Equal(r.Tags, map[string]string{"team": "green"}) {
			t.Errorf("new entry %s: %+v", id, r)
		}
	}
	e.minute()
	if got := read(); len(got) != 0 {
		t.Errorf("nothing changed: %v", got)
	}
}

// A refusal that is not about tags stays what it is: an error, and the feed is not acknowledged.
func TestARefusalThatIsNotAboutTagsStaysAnError(t *testing.T) {
	for name, labels := range map[string]map[string]string{"with tags": {"team": "red"}, "without": nil} {
		t.Run(name, func(t *testing.T) {
			e, _, ts := tagEnv(t, true, "team")
			ts.bad = "repo-a1"
			order(e.addChild("uid-a", "alice"), "a1", labels)
			e.r.Step(ctxBG)
			e.r.Wait()
			if _, there := keep(e, "alice")["repo-a1"]; there || len(e.sink.heartbeats(showback.FeedExternal, showback.StatusOK)) != 0 {
				t.Error("the entry was refused, and the feed says ok")
			}
		})
	}
}

// A list that is gone takes the tags off every open entry, once, and is said once; when it is back, so are they.
func TestAListThatIsGoneIsSaid(t *testing.T) {
	e, tp, _ := tagEnv(t, true, "team")
	said := 0
	e.r.Log = funcr.New(func(_, args string) {
		if strings.Contains(args, "holds no key") {
			said++
		}
	}, funcr.Options{})
	order(e.addChild("uid-a", "alice"), "a1", map[string]string{"team": "red"})
	e.r.Step(ctxBG)
	e.r.Wait()
	keep(e, "alice")
	if said != 0 {
		t.Fatal("a list with a key is not gone")
	}
	for round := 1; round <= 2; round++ {
		tp.keys = nil
		e.minute()
		if got := keep(e, "alice"); len(got) != 2 || len(got["a1"].Tags) != 0 || len(got["repo-a1"].Tags) != 0 || got["a1"].EndedAt != nil {
			t.Fatalf("list gone: %v", got)
		}
		for i := 0; i < 5; i++ {
			e.minute()
		}
		if got := keep(e, "alice"); len(got) != 0 {
			t.Errorf("one revision is enough: %v", got)
		}
		if said != round {
			t.Errorf("said %d times, want %d", said, round)
		}
		tp.keys = []string{"team"}
		e.minute()
		if got := keep(e, "alice"); got["repo-a1"].Tags["team"] != "red" {
			t.Errorf("list back: %v", got)
		}
	}
}

// A showback that does not take tags on a ledger entry gets none, and everything else is as with the setting off; compute carries the tags.
func TestAnOlderShowbackGetsLedgerEntriesWithoutTags(t *testing.T) {
	run := func(on bool) (*env, *tagSink) {
		e, _, ts := tagEnv(t, on, "team")
		ts.err = tooOld
		order(e.addChild("uid-a", "alice"), "a1", map[string]string{"team": "red"})
		runWindow(e)
		return e, ts
	}
	off, _ := run(false)
	on, ts := run(true)
	if ts.refused != 0 {
		t.Errorf("%d posts were refused", ts.refused)
	}
	if len(on.sink.revs) == 0 || !reflect.DeepEqual(on.sink.revs, off.sink.revs) || !reflect.DeepEqual(on.sink.observed, off.sink.observed) || !reflect.DeepEqual(on.sink.hbs, off.sink.hbs) {
		t.Error("ledger entries, observed totals or heartbeats differ from those with the setting off")
	}
	if got := cpuRow(t, on, "alice", "a1", t0).Tags["team"]; got != "red" {
		t.Errorf("compute record: team=%q", got)
	}
	// showback is upgraded: the entries get their tags at the next refresh.
	keep(on, "alice")
	ts.err = nil
	on.minute()
	if got := keep(on, "alice"); got["repo-a1"].Tags["team"] != "red" {
		t.Errorf("after the upgrade: %v", got)
	}
}

// What cannot be read now changes nothing: after a start that reads neither the list nor showback's answer the open entries keep their
// tags, and a list that was read stays in use.
func TestAnUnreadableListChangesNoTags(t *testing.T) {
	for _, what := range []string{"list", "showback"} {
		t.Run(what, func(t *testing.T) {
			e, tp, ts := tagEnv(t, true, "team")
			api := e.addChild("uid-a", "alice")
			order(api, "a1", map[string]string{"team": "red"})
			e.r.Step(ctxBG)
			e.r.Wait()
			keep(e, "alice")

			fail := func(err error) {
				if what == "list" {
					tp.err = err
				} else {
					ts.err = err
				}
			}
			restarted := newEnv(t).r // a new process: nothing known
			restarted.Cfg, restarted.Parent, restarted.Open, restarted.Sink, restarted.Now = e.r.Cfg, tp, e.open, ts, e.r.Now
			e.r = restarted
			fail(errors.New("no answer"))
			e.minute()
			e.minute()
			if got := keep(e, "alice"); len(got) != 0 {
				t.Fatalf("a failed read changed entries: %v", got)
			}
			fail(nil)
			e.minute()
			if got := keep(e, "alice"); len(got) != 0 {
				t.Fatalf("nothing changed, and entries were posted: %v", got)
			}
			fail(errors.New("no answer"))
			api.comps[0] = labelled(api.comps[0], map[string]string{"team": "green"})
			e.minute()
			if got := keep(e, "alice"); got["repo-a1"].Tags["team"] != "green" {
				t.Errorf("the known list or answer must stay in use: %v", got)
			}
		})
	}
}

// Off: neither the list nor showback is asked and no label goes anywhere. Entries that carry tags from before lose them in one new
// revision, so that an older collector can take over afterwards.
func TestOrderTagsOff(t *testing.T) {
	e, tp, ts := tagEnv(t, true, "team")
	api := e.addChild("uid-a", "alice")
	order(api, "a1", map[string]string{"team": "red"})
	e.r.Step(ctxBG)
	e.r.Wait()
	keep(e, "alice")
	e.r.Cfg.OrderTags = false
	tp.reads, ts.asked = 0, 0
	e.minute()
	got := keep(e, "alice")
	if len(got) != 2 || got["a1"].Tags != nil || got["repo-a1"].Tags != nil || got["a1"].EndedAt != nil {
		t.Errorf("switched off: %v", got)
	}
	for i := 0; i < 11; i++ {
		e.minute()
	}
	if again := keep(e, "alice"); len(again) != 0 {
		t.Errorf("one revision is enough: %v", again)
	}
	if tp.reads != 0 || ts.asked != 0 {
		t.Errorf("read while off: list %d, showback %d", tp.reads, ts.asked)
	}
	if _, there := cpuRow(t, e, "alice", "a1", t0.Add(5*time.Minute)).Tags["team"]; there {
		t.Error("a compute record has a tag while the setting is off")
	}
}

func TestKubeParentTagKeys(t *testing.T) {
	cs := kubefake.NewSimpleClientset(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "krateo-system", Name: "cmp-tag-properties"},
		Data: map[string]string{"keys": "team, cost-center\nbasis bad/key team env", "other": "nothing"}})
	p := &KubeParent{CS: cs, TagKeysFrom: &TagKeysRef{Namespace: "krateo-system", Name: "cmp-tag-properties", Key: "keys"}}
	got, err := p.TagKeys(ctxBG)
	if err != nil || !reflect.DeepEqual(got, []string{"team", "cost-center", "env"}) {
		t.Errorf("%v %v", got, err)
	}
	for _, a := range cs.Actions() {
		if a.GetVerb() != "get" || a.GetResource().Resource != "configmaps" {
			t.Errorf("needs more than get on the ConfigMap: %s %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
	p.TagKeysFrom.Name = "absent"
	if got, err := p.TagKeys(ctxBG); err != nil || len(got) != 0 {
		t.Errorf("a list that does not exist holds no key: %v %v", got, err)
	}
	cs.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, apierrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "x", nil)
	})
	if _, err := p.TagKeys(ctxBG); err == nil {
		t.Error("a refused read is not an empty list")
	}
}

func TestParseTagKeysRef(t *testing.T) {
	if r, err := ParseTagKeysRef(""); r != nil || err != nil {
		t.Errorf("%v %v", r, err)
	}
	if r, err := ParseTagKeysRef("a/b/c"); err != nil || *r != (TagKeysRef{"a", "b", "c"}) {
		t.Errorf("%v %v", r, err)
	}
	for _, s := range []string{"a", "a/b", "a//c", "a/b/c/d"} {
		if _, err := ParseTagKeysRef(s); err == nil {
			t.Errorf("%q accepted", s)
		}
	}
}
