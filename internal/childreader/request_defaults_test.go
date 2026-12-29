package childreader

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// lrParent is a fake parent that can also read LimitRange defaults.
type lrParent struct {
	*fakeParent
	lmu   sync.Mutex
	d     RequestDefaults
	err   error
	calls []string
}

func (p *lrParent) LimitRangeDefaults(_ context.Context, ns string) (RequestDefaults, error) {
	p.lmu.Lock()
	defer p.lmu.Unlock()
	p.calls = append(p.calls, ns)
	return p.d, p.err
}

func (p *lrParent) set(d RequestDefaults, err error) {
	p.lmu.Lock()
	p.d, p.err = d, err
	p.lmu.Unlock()
}

var stdDefaults = RequestDefaults{CPU: 0.05, MemGiB: 0.0625, HasCPU: true, HasMem: true}

func podNoRequest(ns, name string, labels map[string]string, start time.Time) corev1.Pod {
	p := pod(ns, name, labels, "1", "1Gi", start)
	p.Spec.Containers[0].Resources = corev1.ResourceRequirements{}
	return p
}

func defaultsEnv(t *testing.T, d RequestDefaults) (*env, *lrParent, *fakeAPI, *prometheus.Registry) {
	t.Helper()
	e := newEnv(t)
	reg := prometheus.NewRegistry()
	e.r.Metrics = NewMetrics(reg)
	lp := &lrParent{fakeParent: e.parent, d: d}
	e.r.Parent = lp
	e.r.Cfg.RequestDefaults = true
	api := e.addChild("uid-parent", "alice")
	e.parent.kinds = map[string]KindEntry{"WebApp": {Blueprint: "web-app"}}
	return e, lp, api, reg
}

func TestRequestDefaultsFillAContainerThatStatesNone(t *testing.T) {
	e, lp, api, reg := defaultsEnv(t, stdDefaults)
	old := t0.Add(-time.Hour)
	zero := podNoRequest("apps", "zero", map[string]string{CompositionIDLabel: "ghost-web", CompositionKindLabel: "WebApp"}, old)
	zero.Spec.Containers[0].Resources.Requests = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("0"), corev1.ResourceMemory: resource.MustParse("0")}
	api.pods = []corev1.Pod{
		podNoRequest("krateo-system", "bare", nil, old),           // states nothing: 0.05 core, 64 MiB
		pod("krateo-system", "stated", nil, "250m", "512Mi", old), // states both: untouched
		zero, // states 0: stays 0
	}
	runWindow(e)

	cpu, mem := usageBy(e, MetricCPU), usageBy(e, MetricMemory)
	k := "selfservice-krateo|uid-parent|10:00"
	if u, ok := cpu[k]; !ok || !near(u.Quantity, 0.05+0.25) {
		t.Fatalf("cpu %v want 0.30 (%v)", cpu[k].Quantity, keys(cpu))
	}
	if u := mem[k]; !near(u.Quantity, 0.0625+0.5) {
		t.Fatalf("memory %v want 0.5625", u.Quantity)
	}
	if cpu[k].Tags[TagDefaults] != TagDefaultsLimitRange || mem[k].Tags[TagDefaults] != TagDefaultsLimitRange {
		t.Errorf("a row with a defaulted container does not say so: %v / %v", cpu[k].Tags, mem[k].Tags)
	}
	if _, ok := cpu["web-app|ghost-web|10:00"]; ok {
		t.Errorf("a container that states 0 was given the default: %v", cpu["web-app|ghost-web|10:00"])
	}
	// The observed total (what the page shows) and the attributed rows agree.
	var obs float64
	e.sink.mu.Lock()
	for _, o := range e.sink.observed {
		if o.Metric == MetricCPU && o.WindowStart.Equal(t0) {
			obs = o.Quantity
		}
	}
	e.sink.mu.Unlock()
	if !near(obs, 0.30) {
		t.Errorf("observed total %v want 0.30", obs)
	}
	if len(lp.calls) == 0 || lp.calls[0] != "tenant-alice" {
		t.Errorf("the LimitRanges were read for %v, want the namespace of the child's composition", lp.calls)
	}
	if n := gaugeValue(t, reg, "child_reader_request_defaults_children", "state", "applied"); n != 1 {
		t.Errorf("applied children %v", n)
	}
}

func TestRequestDefaultsOffIsWhatItWas(t *testing.T) {
	e := newEnv(t)
	lp := &lrParent{fakeParent: e.parent, d: stdDefaults}
	e.r.Parent = lp
	api := e.addChild("uid-parent", "alice")
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{podNoRequest("krateo-system", "bare", nil, old), pod("krateo-system", "stated", nil, "250m", "512Mi", old)}
	runWindow(e)
	cpu := usageBy(e, MetricCPU)
	k := "selfservice-krateo|uid-parent|10:00"
	if !near(cpu[k].Quantity, 0.25) {
		t.Errorf("cpu %v want 0.25: the default was counted with the switch off", cpu[k].Quantity)
	}
	if _, ok := cpu[k].Tags[TagDefaults]; ok {
		t.Errorf("a tag with the switch off: %v", cpu[k].Tags)
	}
	if len(lp.calls) != 0 {
		t.Errorf("LimitRanges were read with the switch off: %v", lp.calls)
	}
}

func TestPodLevelWithoutDefaultsIsPodLevel(t *testing.T) {
	old := t0.Add(-time.Hour)
	p := pod("a", "p", nil, "250m", "512Mi", old)
	p2 := podNoRequest("a", "q", nil, old)
	p2.Spec.Containers = append(p2.Spec.Containers, p.Spec.Containers[0])
	usage := map[string]PodUsage{"a/p": {CPU: map[string]float64{"main": 0.9}, MemGiB: map[string]float64{"main": 0.1}}}
	for _, pp := range []*corev1.Pod{&p, &p2} {
		c1, m1, u1 := podLevel(pp, usage, true)
		c2, m2, u2, f, _, _ := podLevelWith(pp, usage, true, nil, Ceiling{})
		if c1 != c2 || m1 != m2 || u1 != u2 || f {
			t.Errorf("%s: podLevel %v %v %v, podLevelWith(nil) %v %v %v filled=%v", pp.Name, c1, m1, u1, c2, m2, u2, f)
		}
	}
}

func TestEffectiveRequests(t *testing.T) {
	d := stdDefaults
	mk := func(requests, limits corev1.ResourceList) corev1.Container {
		return corev1.Container{Name: "c", Resources: corev1.ResourceRequirements{Requests: requests, Limits: limits}}
	}
	rl := func(cpu, mem string) corev1.ResourceList {
		l := corev1.ResourceList{}
		if cpu != "" {
			l[corev1.ResourceCPU] = resource.MustParse(cpu)
		}
		if mem != "" {
			l[corev1.ResourceMemory] = resource.MustParse(mem)
		}
		return l
	}
	cases := []struct {
		name       string
		cs         []corev1.Container
		init       []corev1.Container
		cpu, mem   float64
		wantFilled bool
	}{
		{"nothing stated", []corev1.Container{mk(nil, nil)}, nil, 0.05, 0.0625, true},
		{"cpu stated, memory not", []corev1.Container{mk(rl("200m", ""), nil)}, nil, 0.2, 0.0625, true},
		{"both stated", []corev1.Container{mk(rl("200m", "1Gi"), nil)}, nil, 0.2, 1, false},
		{"zero is stated", []corev1.Container{mk(rl("0", "0"), nil)}, nil, 0, 0, false},
		{"a limit and no request is the request", []corev1.Container{mk(nil, rl("500m", "2Gi"))}, nil, 0.5, 2, false},
		{"two containers, one bare", []corev1.Container{mk(rl("100m", "128Mi"), nil), mk(nil, nil)}, nil, 0.15, 0.125 + 0.0625, true},
		{"init containers are not counted and not filled", []corev1.Container{mk(rl("100m", "128Mi"), nil)}, []corev1.Container{mk(nil, nil)}, 0.1, 0.125, false},
	}
	for _, c := range cases {
		p := &corev1.Pod{Spec: corev1.PodSpec{Containers: c.cs, InitContainers: c.init}}
		cpu, mem, filled := effectiveRequests(p, d)
		if !near(cpu, c.cpu) || !near(mem, c.mem) || filled != c.wantFilled {
			t.Errorf("%s: %v %v filled=%v, want %v %v filled=%v", c.name, cpu, mem, filled, c.cpu, c.mem, c.wantFilled)
		}
	}
	// No defaults known: nothing is filled.
	cpu, mem, filled := effectiveRequests(&corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{mk(nil, nil)}}}, RequestDefaults{})
	if cpu != 0 || mem != 0 || filled {
		t.Errorf("no defaults: %v %v %v", cpu, mem, filled)
	}
}

func TestDefaultsFromLimitRanges(t *testing.T) {
	lr := func(name string, t corev1.LimitType, defReq corev1.ResourceList) corev1.LimitRange {
		return corev1.LimitRange{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.LimitRangeSpec{Limits: []corev1.LimitRangeItem{{Type: t, DefaultRequest: defReq}}}}
	}
	req := func(cpu, mem string) corev1.ResourceList {
		l := corev1.ResourceList{}
		if cpu != "" {
			l[corev1.ResourceCPU] = resource.MustParse(cpu)
		}
		if mem != "" {
			l[corev1.ResourceMemory] = resource.MustParse(mem)
		}
		return l
	}
	if d := DefaultsFromLimitRanges(nil); d.Any() {
		t.Errorf("no LimitRange: %+v", d)
	}
	d := DefaultsFromLimitRanges([]corev1.LimitRange{lr("a", corev1.LimitTypeContainer, req("50m", "64Mi"))})
	if !d.HasCPU || !d.HasMem || !near(d.CPU, 0.05) || !near(d.MemGiB, 0.0625) {
		t.Errorf("one LimitRange: %+v", d)
	}
	// A Pod-type item and a PersistentVolumeClaim-type item are not a container default.
	if d := DefaultsFromLimitRanges([]corev1.LimitRange{lr("a", corev1.LimitTypePod, req("50m", "64Mi"))}); d.Any() {
		t.Errorf("pod-type item read as a container default: %+v", d)
	}
	// Several: another LimitRange fills what the first leaves out; where two set the same resource the lowest value is taken.
	d = DefaultsFromLimitRanges([]corev1.LimitRange{lr("b", corev1.LimitTypeContainer, req("", "1Gi")), lr("a", corev1.LimitTypeContainer, req("100m", ""))})
	if !near(d.CPU, 0.1) || !near(d.MemGiB, 1) {
		t.Errorf("two LimitRanges that set different resources: %+v", d)
	}
	if d.Several {
		t.Errorf("two LimitRanges that set different resources are not several: %+v", d)
	}
	if d := DefaultsFromLimitRanges([]corev1.LimitRange{lr("a", corev1.LimitTypeContainer, req("50m", "64Mi"))}); d.Several {
		t.Errorf("one LimitRange is not several: %+v", d)
	}
	for _, order := range [][]string{{"a", "b"}, {"b", "a"}} {
		var in []corev1.LimitRange
		for _, n := range order {
			if n == "a" {
				in = append(in, lr("a", corev1.LimitTypeContainer, req("300m", "256Mi")))
			} else {
				in = append(in, lr("b", corev1.LimitTypeContainer, req("200m", "512Mi")))
			}
		}
		d = DefaultsFromLimitRanges(in)
		if !d.Several {
			t.Errorf("two LimitRanges that set the same resources are not reported as several, order %v", order)
		}
		if !near(d.CPU, 0.2) || !near(d.MemGiB, 0.25) {
			t.Errorf("two LimitRanges that set the same resources, order %v: want the lowest (cpu 0.2, mem 0.25): %+v", order, d)
		}
	}
}

func TestARequestDefaultsChangeActsFromTheNextWindow(t *testing.T) {
	var s requestDefaultsState
	win := int64(300)
	t0u := t0.Unix()
	a := RequestDefaults{CPU: 0.05, HasCPU: true}
	b := RequestDefaults{CPU: 0.10, HasCPU: true}
	s.adopt(a, t0u+10, win)
	if got := s.defaultsFor(t0u+20, win); got != a {
		t.Fatalf("first read not applied at once: %+v", got)
	}
	s.adopt(b, t0u+60, win) // changed inside the window 10:00-10:05
	if got := s.defaultsFor(t0u+120, win); got != a {
		t.Errorf("a change acted inside the window it was read in: %+v", got)
	}
	if got := s.defaultsFor(t0u+301, win); got != b {
		t.Errorf("the change did not act from the next window: %+v", got)
	}
	// A change that is undone before the window ends never acts.
	var u requestDefaultsState
	u.adopt(a, t0u+10, win)
	u.adopt(b, t0u+20, win)
	u.adopt(a, t0u+30, win)
	if got := u.defaultsFor(t0u+400, win); got != a {
		t.Errorf("a change that was undone inside its window acted: %+v", got)
	}
}

func TestAnUnreadableLimitRangeIsCountedAndKeepsTheLastKnown(t *testing.T) {
	e, lp, api, reg := defaultsEnv(t, stdDefaults)
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{podNoRequest("krateo-system", "bare", nil, old)}
	e.r.Step(ctxBG)
	e.r.Wait()
	// refused from now on
	lp.set(RequestDefaults{}, errors.New("forbidden: limitranges is forbidden"))
	for i := 0; i < 6; i++ {
		e.minute()
	}
	cpu := usageBy(e, MetricCPU)
	k := "selfservice-krateo|uid-parent|10:00"
	if u, ok := cpu[k]; !ok || !near(u.Quantity, 0.05) {
		t.Errorf("the last known defaults were not kept: %v (%v)", cpu[k].Quantity, keys(cpu))
	}
	if n := counter(t, reg, "child_reader_refresh_failures_total", "what", "limitranges"); n < 1 {
		t.Errorf("a refused read is not counted (%v)", n)
	}
	if n := gaugeValue(t, reg, "child_reader_request_defaults_children", "state", "unreadable"); n != 1 {
		t.Errorf("unreadable children %v", n)
	}
}

func TestARefusedFirstReadCountsWithoutDefaultsAndSaysSo(t *testing.T) {
	e, _, api, reg := defaultsEnv(t, RequestDefaults{})
	e.r.Parent.(*lrParent).set(RequestDefaults{}, errors.New("forbidden"))
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{podNoRequest("krateo-system", "bare", nil, old), pod("krateo-system", "stated", nil, "250m", "512Mi", old)}
	runWindow(e)
	cpu := usageBy(e, MetricCPU)
	k := "selfservice-krateo|uid-parent|10:00"
	if u, ok := cpu[k]; !ok || !near(u.Quantity, 0.25) {
		t.Errorf("without defaults the row is the stated requests: %v", cpu[k].Quantity)
	}
	if _, ok := cpu[k].Tags[TagDefaults]; ok {
		t.Errorf("tag without a default applied: %v", cpu[k].Tags)
	}
	if n := gaugeValue(t, reg, "child_reader_request_defaults_children", "state", "unreadable"); n != 1 {
		t.Errorf("unreadable children %v", n)
	}
}

func TestNoSnapshotBeforeTheFirstLimitRangeAnswer(t *testing.T) {
	e, _, api, reg := defaultsEnv(t, stdDefaults)
	api.pods = []corev1.Pod{podNoRequest("krateo-system", "bare", nil, t0.Add(-time.Hour))}
	e.r.Step(ctxBG)
	e.r.Wait()
	// Forget the answer: the child's read is outstanding, as before the first refresh has read its namespace.
	for _, st := range e.r.states {
		st.mu.Lock()
		st.reqDef = requestDefaultsState{}
		st.mu.Unlock()
	}
	before := counter(t, reg, "child_reader_polls_total", "result", "incomplete")
	e.sink.mu.Lock()
	wrote := len(e.sink.usage) + len(e.sink.observed)
	e.sink.mu.Unlock()
	for _, st := range e.r.states {
		e.r.poll(ctxBG, st)
	}
	if n := counter(t, reg, "child_reader_polls_total", "result", "incomplete"); n != before+1 {
		t.Errorf("the poll was not deferred (%v -> %v)", before, n)
	}
	e.sink.mu.Lock()
	after := len(e.sink.usage) + len(e.sink.observed)
	e.sink.mu.Unlock()
	if after != wrote {
		t.Errorf("rows written before the first answer: %d -> %d", wrote, after)
	}
}

func gaugeValue(t *testing.T, reg *prometheus.Registry, name, label, value string) float64 {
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
					return m.GetGauge().GetValue()
				}
			}
		}
	}
	return -1
}

func TestSeveralLimitRangesInANamespaceAreCounted(t *testing.T) {
	d := stdDefaults
	d.Several = true
	e, _, api, reg := defaultsEnv(t, d)
	api.pods = []corev1.Pod{podNoRequest("krateo-system", "bare", nil, t0.Add(-time.Hour))}
	e.r.Step(ctxBG)
	e.r.Wait()
	if n := gaugeValue(t, reg, "child_reader_request_defaults_children", "state", "several"); n != 1 {
		t.Errorf("several %v, want 1", n)
	}
	if n := gaugeValue(t, reg, "child_reader_request_defaults_children", "state", "applied"); n != 1 {
		t.Errorf("a namespace with several is still applied: %v", n)
	}
}

// The first read is refused, the child is sampled without defaults, then a read succeeds inside the window: that window keeps the
// figure it has been accumulating (without), the next one has the defaults from the first sample that covers only that window (one poll
// later, so the next window's first minute is still without them: the figure can be low there, never high).
func TestAFirstRefusedReadThatSucceedsInsideTheWindowActsFromTheNextWindow(t *testing.T) {
	e, lp, api, _ := defaultsEnv(t, RequestDefaults{})
	lp.set(RequestDefaults{}, errors.New("forbidden"))
	old := t0.Add(-time.Hour)
	api.pods = []corev1.Pod{podNoRequest("krateo-system", "bare", nil, old), pod("krateo-system", "stated", nil, "250m", "512Mi", old)}
	e.r.Step(ctxBG)
	e.r.Wait()
	e.minute()
	lp.set(stdDefaults, nil) // answers from the second minute, inside the window 10:00-10:05
	for i := 0; i < 11; i++ {
		e.minute()
	}
	cpu := usageBy(e, MetricCPU)
	first, second := cpu["selfservice-krateo|uid-parent|10:00"], cpu["selfservice-krateo|uid-parent|10:05"]
	if !near(first.Quantity, 0.25) {
		t.Errorf("the window in which the first good read came changed: %v, want 0.25 (the stated request alone)", first.Quantity)
	}
	if _, ok := first.Tags[TagDefaults]; ok {
		t.Errorf("tag in the window that was accumulated without defaults: %v", first.Tags)
	}
	if !near(second.Quantity, 0.295) {
		t.Errorf("the next window: %v, want 0.295 (the first poll of it still without defaults, the rest with: 0.25 for 30 s, 0.30 for 270 s)", second.Quantity)
	}
}
