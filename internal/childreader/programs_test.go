package childreader

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

// programsParent is the fake parent with platform programs.
type programsParent struct {
	*fakeParent
	p     Programs
	err   error
	asked []string
}

func (p *programsParent) PlatformPrograms(_ context.Context, ns string, _ [][]string, _ bool) (Programs, error) {
	p.asked = append(p.asked, ns)
	return p.p, p.err
}

func TestPlatformProgramsAreCountedOnThePlatformLine(t *testing.T) {
	for name, c := range map[string]struct {
		selectors []string
		err       error
		cpu       float64
		asked     bool
	}{
		"no selector": {nil, nil, 0, false},
		"selected":    {[]string{"app=x"}, nil, 2, true},
		"refused":     {[]string{"app=x"}, errors.New("forbidden"), 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			api := e.addChild("uid-1", "alice")
			api.pods = []corev1.Pod{pod("apps", "own", nil, "1", "1Gi", t0.Add(-time.Hour))}
			pp := &programsParent{fakeParent: e.parent, err: c.err, p: Programs{Pods: []corev1.Pod{pod("tenant-alice", "control", nil, "2", "1Gi", t0.Add(-time.Hour))}}}
			e.r.Parent = pp
			e.r.Cfg.PlatformSelectors = c.selectors
			runWindow(e)
			var platform, own float64
			for _, u := range usageBy(e, MetricCPU) {
				if !u.WindowStart.Equal(t0) {
					continue
				}
				if u.CompositionID == "uid-1" {
					platform += u.Quantity
				} else {
					own += u.Quantity
				}
			}
			if !near(platform, c.cpu) || !near(own, 1) {
				t.Errorf("platform %v (want %v), own %v (want 1)", platform, c.cpu, own)
			}
			if (len(pp.asked) > 0) != c.asked {
				t.Errorf("asked %v", pp.asked)
			}
		})
	}
}

func TestKubeParentReadsOnlySelectedProgramsAndTheirClaims(t *testing.T) {
	claim := func(name string, l map[string]string) *corev1.PersistentVolumeClaim {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, Labels: l}}
	}
	prog := func(name string, l map[string]string, mounts string) *corev1.Pod {
		p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, Labels: l},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "main", Resources: corev1.ResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("1")}}}}}}
		if mounts != "" {
			p.Spec.Volumes = []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: mounts}}}}
		}
		return p
	}
	cs := kubefake.NewSimpleClientset(
		prog("a", map[string]string{"app": "x"}, "mounted"), prog("b", map[string]string{"app": "y"}, ""), prog("other", map[string]string{"app": "z"}, "private"),
		claim("mounted", nil), claim("labelled", map[string]string{"app": "y"}), claim("private", map[string]string{"app": "z"}))
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{metricsGVR: "PodMetricsList"})
	got, err := (&KubeParent{CS: cs, Dyn: dyn}).PlatformPrograms(context.Background(), "ns", [][]string{{"app=x", "app in (x,y)"}}, false)
	if err != nil {
		t.Fatal(err)
	}
	var pods, claims []string
	for _, p := range got.Pods {
		pods = append(pods, p.Name)
	}
	for _, c := range got.PVCs {
		claims = append(claims, c.Name)
	}
	if len(pods) != 2 || pods[0] != "a" || pods[1] != "b" || len(claims) != 2 || claims[0] != "labelled" || claims[1] != "mounted" {
		t.Errorf("pods %v claims %v", pods, claims)
	}
	for _, a := range dyn.Actions() {
		t.Errorf("use figures were not asked for: %v", a)
	}
}

func TestParseSelectors(t *testing.T) {
	for in, ok := range map[string]bool{"": true, "[]": true, `["app=x","a in (b,c),!d"]`: true, `[""]`: false, `["  "]`: false, `["=="]`: false, `app=x`: false, `["release={compositionName}"]`: true, `["release={other}"]`: false, `["release={spec.instanceName},a={spec.x.y}"]`: true} {
		if _, err := ParseSelectors(in); (err == nil) != ok {
			t.Errorf("%q: %v", in, err)
		}
	}
}

// Two platforms of one customer in one namespace, each with a control program and a disk labelled with its composition's name.
func TestTwoPlatformsInOneNamespace(t *testing.T) {
	prog := func(release, cpu string) []runtime.Object {
		l := map[string]string{"app": "x", "release": release}
		p := pod("tenant-alice", "control-"+release, l, cpu, "1Gi", t0.Add(-time.Hour))
		return []runtime.Object{&p}
	}
	for name, c := range map[string]struct {
		selector   string
		one, two   float64
		errorSaid  bool
	}{
		"with the placeholder each counts its own":     {"app=x,release={compositionName}", 2, 3, false},
		"without it neither counts the shared programs": {"app=x", 0, 0, true},
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.addChild("uid-1", "alice")
			e.addChild("uid-2", "alice")
			e.parent.children[0].Name, e.parent.children[1].Name = "one", "two"
			cs := kubefake.NewSimpleClientset(append(prog("one", "2"), prog("two", "3")...)...)
			e.r.Parent = &realPrograms{fakeParent: e.parent, KubeParent: &KubeParent{CS: cs, Dyn: dynfake.NewSimpleDynamicClient(runtime.NewScheme())}}
			e.r.Cfg.PlatformSelectors = []string{c.selector}
			e.r.Cfg.UseFigures = UseOff
			var mu sync.Mutex
			var lines []string
			e.r.Log = funcr.New(func(_, args string) { mu.Lock(); lines = append(lines, args); mu.Unlock() }, funcr.Options{})
			runWindow(e)
			got := map[string]float64{}
			for _, u := range usageBy(e, MetricCPU) {
				if u.WindowStart.Equal(t0) {
					got[u.CompositionID] += u.Quantity
				}
			}
			if !near(got["uid-1"], c.one) || !near(got["uid-2"], c.two) {
				t.Errorf("one %v two %v, want %v %v", got["uid-1"], got["uid-2"], c.one, c.two)
			}
			all := strings.Join(lines, "\n")
			if strings.Contains(all, ProgramsMissingMarker) != c.errorSaid {
				t.Errorf("error said %v, want %v", !c.errorSaid, c.errorSaid)
			}
			if strings.Contains(all, "control-") {
				t.Errorf("a program's name was logged")
			}
		})
	}
}

// realPrograms is the fake parent with the real reading of platform programs.
type realPrograms struct {
	*fakeParent
	*KubeParent
}

func (p *realPrograms) Children(ctx context.Context) ([]Child, []string, error) { return p.fakeParent.Children(ctx) }
func (p *realPrograms) MeterDefinitions(ctx context.Context) ([]MeterDefinition, int, error) {
	return p.fakeParent.MeterDefinitions(ctx)
}
func (p *realPrograms) KindMap(ctx context.Context) (map[string]KindEntry, []string, error) {
	return p.fakeParent.KindMap(ctx)
}
func (p *realPrograms) Kubeconfig(ctx context.Context, ns string, ref SecretRef) ([]byte, error) {
	return p.fakeParent.Kubeconfig(ctx, ns, ref)
}
func (p *realPrograms) SetMeterStatus(ctx context.Context, name string, w, o int) error {
	return p.fakeParent.SetMeterStatus(ctx, name, w, o)
}

func TestEveryMissedReadOfPlatformProgramsIsSaid(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.r.Parent = &programsParent{fakeParent: e.parent, err: errors.New("boom")}
	e.r.Cfg.PlatformSelectors = []string{"app=x"}
	var lines []string
	e.r.Log = funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{})
	runWindow(e)
	n := 0
	for _, l := range lines {
		if strings.Contains(l, ProgramsMissingMarker) {
			n++
		}
	}
	if n != 7 { // one per snapshot of the window's run, none held back
		t.Errorf("%d lines", n)
	}
}

func TestSelectorsFilledFromTheComposition(t *testing.T) {
	sel := []string{"release={spec.instanceName},tier={spec.a.b}", "owner={compositionName}"}
	if got := SpecFields(sel); len(got) != 2 || got[0] != "instanceName" || got[1] != "a.b" {
		t.Errorf("fields %v", got)
	}
	u := &unstructured.Unstructured{Object: map[string]any{"spec": map[string]any{"instanceName": "blue", "a": map[string]any{"b": "gold"}, "password": "p"}}}
	fields := specValues(u, SpecFields(sel))
	if len(fields) != 2 {
		t.Errorf("kept %d fields", len(fields))
	}
	got, err := FillSelectors(sel, "mine", fields)
	if err != nil || got[0] != "release=blue,tier=gold" || got[1] != "owner=mine" {
		t.Errorf("%v %v", got, err)
	}
	for name, f := range map[string]map[string]string{"missing": {"a.b": "gold"}, "not a label value": {"instanceName": "x,y", "a.b": "gold"}} {
		if _, err := FillSelectors(sel, "mine", f); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestSelectorsThatMatchNothingAreSaid(t *testing.T) {
	e := newEnv(t)
	e.addChild("uid-1", "alice")
	e.r.Parent = &programsParent{fakeParent: e.parent}
	e.r.Cfg.PlatformSelectors = []string{"app=x"}
	var lines []string
	e.r.Log = funcr.New(func(_, args string) { lines = append(lines, args) }, funcr.Options{})
	runWindow(e)
	if all := strings.Join(lines, "\n"); !strings.Contains(all, ProgramsMissingMarker) {
		t.Error("nothing said")
	}
}
