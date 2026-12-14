package childreader

import (
	"context"
	"errors"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	clienttesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func svcDef(name string) MeterDefinition {
	return MeterDefinition{Name: name, Metric: "net.service", Unit: "service", Kind: "Service", Quantity: Quantity{Value: 1}}
}

func TestMeterStatusCountsChildrenAndObjects(t *testing.T) {
	e := newEnv(t)
	a := e.addChild("u-a", "alice")
	b := e.addChild("u-b", "bob")
	c := e.addChild("u-c", "carol")
	e.parent.defs = []MeterDefinition{svcDef("services"), {Name: "volumes", Metric: "vol", Unit: "vol", Kind: "Volume", Quantity: Quantity{Value: 1}}}
	a.objs["/Service"] = []unstructured.Unstructured{managed("", "Service", "s1", "x1", "", nil), managed("", "Service", "s2", "x2", "", nil)}
	b.objs["/Service"] = []unstructured.Unstructured{managed("", "Service", "s3", "x3", "", nil)}
	c.notServed["/Service"] = true // a child that cannot list the kind is not watching it
	a.notServed["/Volume"], b.notServed["/Volume"], c.notServed["/Volume"] = true, true, true
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute()
	got := e.parent.patchesOf("services")
	if len(got) != 1 || got[0].watched != 2 || got[0].observed != 3 {
		t.Fatalf("services: %+v", got)
	}
	if v := e.parent.patchesOf("volumes"); len(v) != 1 || v[0].watched != 0 || v[0].observed != 0 {
		t.Fatalf("a kind no child serves is written as zero, after the cycle: %+v", v)
	}
}

func TestMeterStatusWaitsForTheFirstCycle(t *testing.T) {
	e := newEnv(t)
	e.addChild("u-a", "alice")
	e.parent.defs = []MeterDefinition{svcDef("services")}
	// Refresh only: the child was not polled yet, so nothing true can be said.
	e.r.Step(ctxBG)
	if n := len(e.parent.patches); n != 0 {
		t.Fatalf("written before any child was polled: %+v", e.parent.patches)
	}
	e.r.Wait()
	e.minute()
	if n := len(e.parent.patchesOf("services")); n != 1 {
		t.Fatalf("patches %d", n)
	}
}

func TestMeterStatusOnlyOnChange(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("u-a", "alice")
	e.parent.defs = []MeterDefinition{svcDef("services")}
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute() // first write
	for i := 0; i < 4; i++ {
		e.minute() // unchanged: no write
	}
	if n := len(e.parent.patchesOf("services")); n != 1 {
		t.Fatalf("unchanged values were rewritten: %d", n)
	}
	api.objs["/Service"] = []unstructured.Unstructured{managed("", "Service", "s1", "x1", "", nil)}
	e.minute() // read
	e.minute() // published
	g := e.parent.patchesOf("services")
	if len(g) != 2 || g[1].observed != 1 || g[1].watched != 1 {
		t.Fatalf("%+v", g)
	}
}

func TestMeterStatusAtMostOncePerMinute(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.Poll = 10 * time.Second
	e.r.Cfg.Tick = 10 * time.Second
	api := e.addChild("u-a", "alice")
	e.parent.defs = []MeterDefinition{svcDef("services")}
	e.r.Step(ctxBG)
	e.r.Wait()
	// The count flips on every 10 s poll for four minutes.
	for i := 0; i < 24; i++ {
		if i%2 == 0 {
			api.objs["/Service"] = []unstructured.Unstructured{managed("", "Service", "s1", "x1", "", nil)}
		} else {
			api.objs["/Service"] = nil
		}
		e.now = e.now.Add(10 * time.Second)
		e.r.Step(ctxBG)
		e.r.Wait()
	}
	if n := len(e.parent.patchesOf("services")); n < 2 || n > 5 {
		t.Fatalf("%d writes in 4 minutes: want at most one per minute (and some)", n)
	}
}

func TestMeterStatusFailedChildIsNotWatching(t *testing.T) {
	e := newEnv(t)
	a := e.addChild("u-a", "alice")
	e.addChild("u-b", "bob")
	e.parent.defs = []MeterDefinition{svcDef("services")}
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute()
	if g := e.parent.patchesOf("services"); len(g) != 1 || g[0].watched != 2 {
		t.Fatalf("%+v", g)
	}
	a.errKind["/Service"] = errors.New("boom")
	e.minute()
	e.minute()
	g := e.parent.patchesOf("services")
	if last := g[len(g)-1]; last.watched != 1 {
		t.Fatalf("a child whose snapshot failed still counted as watching: %+v", g)
	}
}

func TestMeterStatusFailedWriteRetriesAndNothingIsRecorded(t *testing.T) {
	e := newEnv(t)
	e.addChild("u-a", "alice")
	e.parent.defs = []MeterDefinition{svcDef("services")}
	e.parent.patchErr = errors.New("apiserver down")
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute()
	e.parent.mu.Lock()
	e.parent.patchErr = nil
	e.parent.mu.Unlock()
	e.minute() // the retry waits out the minute it is rate limited to
	e.minute()
	if n := len(e.parent.patchesOf("services")); n != 1 {
		t.Fatalf("the failed write was not retried: %d", n)
	}
}

func TestMeterStatusDryRunWritesNothing(t *testing.T) {
	e := newEnv(t)
	e.r.Cfg.DryRun = true
	e.addChild("u-a", "alice")
	e.parent.defs = []MeterDefinition{svcDef("services")}
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute()
	if len(e.parent.patches) != 0 {
		t.Fatalf("%+v", e.parent.patches)
	}
	_ = showback.StatusOK
}

// The real parent patches only the two counts, on the status subresource, as a merge patch.
func TestKubeParentSetMeterStatusPatchesOnlyTheCounts(t *testing.T) {
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(),
		map[schema.GroupVersionResource]string{MeterDefinitionGVR: "MeterDefinitionList"})
	var got clienttesting.PatchAction
	dyn.PrependReactor("patch", "meterdefinitions", func(a clienttesting.Action) (bool, runtime.Object, error) {
		got = a.(clienttesting.PatchAction)
		return true, nil, nil
	})
	p := &KubeParent{Dyn: dyn}
	if err := p.SetMeterStatus(context.Background(), "services", 2, 7); err != nil {
		t.Fatal(err)
	}
	if got == nil || got.GetSubresource() != "status" || got.GetName() != "services" || string(got.GetPatchType()) != "application/merge-patch+json" {
		t.Fatalf("%+v", got)
	}
	if string(got.GetPatch()) != `{"status":{"childrenWatched":2,"objectsObserved":7}}` {
		t.Fatalf("patch body: %s", got.GetPatch())
	}
}
