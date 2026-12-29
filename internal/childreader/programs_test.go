package childreader

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func (p *programsParent) PlatformPrograms(_ context.Context, ns string, _ []string, _ bool) (Programs, error) {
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
	got, err := (&KubeParent{CS: cs, Dyn: dyn}).PlatformPrograms(context.Background(), "ns", []string{"app=x", "app in (x,y)"}, false)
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
	for in, ok := range map[string]bool{"": true, "[]": true, `["app=x","a in (b,c),!d"]`: true, `[""]`: false, `["  "]`: false, `["=="]`: false, `app=x`: false} {
		if _, err := ParseSelectors(in); (err == nil) != ok {
			t.Errorf("%q: %v", in, err)
		}
	}
}
