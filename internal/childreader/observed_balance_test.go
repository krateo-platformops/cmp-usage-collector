package childreader

import (
	"fmt"
	"math"
	"math/rand"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// The observed total of a window must be the sum of what the rows attribute plus what the
// unattributed bucket carries: both are folded from the same per-pod observation over the same
// span. These tests drive the whole path (classifySample, Accumulator, Closed) with pods that
// start between two polls, which is when the two used to disagree.

const poll = time.Minute

func tenantResolver(parent, comp string) *resolver {
	cfg := Config{}.Defaults()
	return &resolver{
		comps:      map[string]compInfo{comp: {blueprint: "web-app", version: "v1", known: true}},
		kinds:      map[string]KindEntry{},
		platformNS: nsSet(cfg.PlatformNamespaces), platformBP: cfg.PlatformBlueprint,
		parentID: parent, parentVer: "v0", parentExists: true,
	}
}

func jobPod(ns, name string, phase corev1.PodPhase, start time.Time, cpu, mem string, labels map[string]string) corev1.Pod {
	st := metav1.NewTime(start)
	return corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: name, Labels: labels},
		Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "c", Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(mem)}}}}},
		Status: corev1.PodStatus{Phase: phase, StartTime: &st},
	}
}

// drive polls once a minute from t0+1m to t0+12m. listed(t) is the child's pod list at t.
// It returns the closed windows and, as a planted control, the observed totals the previous
// code computed: the raw listing's levels over the whole cover of every sample.
func drive(rs *resolver, listed func(t time.Time) []corev1.Pod, pvcs []corev1.PersistentVolumeClaim) (closed []Closed, oldCPU map[time.Time]float64) {
	a := NewAccumulator(5*time.Minute, poll)
	oldCPU = map[time.Time]float64{}
	for i := 1; i <= 12; i++ {
		at := t0.Add(time.Duration(i) * time.Minute)
		pods := listed(at)
		obs, pv := classifySample(rs, pods, pvcs, nil, false)
		a.Add(at, obs, pv)
		var tot float64
		for j := range pods {
			if running(&pods[j]) {
				c, _, _ := podLevel(&pods[j], nil, false)
				tot += c
			}
		}
		ws, _ := WindowOf(at.Add(-poll), 5*time.Minute)
		oldCPU[ws] += tot * poll.Seconds() / 300 // (a sample never straddles a window here)
	}
	closed, _ = a.Take(t0.Add(12*time.Minute+40*time.Second), 30*time.Second, 10*time.Minute)
	return closed, oldCPU
}

func attributed(c Closed, metric string) float64 {
	var s float64
	for _, r := range c.Rows {
		if r.Metric == metric && r.Bucket.CompositionID != "" {
			s += r.Quantity
		}
	}
	return s
}

func requireBalanced(t *testing.T, tenant string, closed []Closed, tol float64) {
	t.Helper()
	if len(closed) == 0 {
		t.Fatalf("%s: no window closed", tenant)
	}
	for _, c := range closed {
		for _, m := range []string{MetricCPU, MetricMemory, MetricPVC} {
			if d := math.Abs(c.Observed[m] - attributed(c, m)); d > tol {
				t.Errorf("%s window %s %s: observed %.15g attributed %.15g (diff %g)", tenant, c.Start.Format("15:04"), m, c.Observed[m], attributed(c, m), d)
			}
		}
	}
}

func TestObservedBalancesWithAJobPodStartingBetweenPolls(t *testing.T) {
	rs := tenantResolver("parent-a", "web-a")
	start := t0.Add(2*time.Minute + 20*time.Second) // c0 + 20 s of the sample at t0+3m
	listed := func(at time.Time) []corev1.Pod {
		pods := []corev1.Pod{jobPod("krateo-system", "steady", corev1.PodRunning, t0.Add(-time.Hour), "250m", "256Mi", nil)}
		if at.After(start) {
			pods = append(pods, jobPod("krateo-system", "job-1", corev1.PodRunning, start, "100m", "128Mi", nil))
		}
		return pods
	}
	closed, old := drive(rs, listed, nil)
	requireBalanced(t, "a", closed, 1e-12)
	// Planted control: the independent total of the previous code over-counts the window by
	// level * 20 s / 300 s, so the same fixture fails without the fix.
	var seen bool
	for _, c := range closed {
		if c.Start.Equal(t0) {
			seen = true
			want := 0.1 * 20.0 / 300.0
			if d := old[c.Start] - attributed(c, MetricCPU); math.Abs(d-want) > 1e-9 {
				t.Errorf("control: previous total exceeds the rows by %g, want %g", d, want)
			}
		}
	}
	if !seen {
		t.Fatal("window t0 not closed")
	}
}

func TestObservedBalancesForTwoTenantsEachWithAJobPod(t *testing.T) {
	// Tenant a: the pod is in a configured platform namespace; tenant b: in a composition's namespace.
	a, b := tenantResolver("parent-a", "web-a"), tenantResolver("parent-b", "web-b")
	sa, sb := t0.Add(2*time.Minute+20*time.Second), t0.Add(7*time.Minute+45*time.Second)
	closedA, _ := drive(a, func(at time.Time) []corev1.Pod {
		if at.After(sa) {
			return []corev1.Pod{jobPod("kube-system", "x", corev1.PodRunning, sa, "100m", "128Mi", nil)}
		}
		return nil
	}, nil)
	lbl := map[string]string{CompositionIDLabel: "web-b"}
	closedB, _ := drive(b, func(at time.Time) []corev1.Pod {
		if at.After(sb) {
			return []corev1.Pod{jobPod("apps", "y", corev1.PodRunning, sb, "300m", "64Mi", lbl)}
		}
		return nil
	}, nil)
	requireBalanced(t, "a", closedA, 1e-12)
	requireBalanced(t, "b", closedB, 1e-12)
}

func TestSucceededPodAddsToNeitherSide(t *testing.T) {
	rs := tenantResolver("parent-a", "web-a")
	closed, _ := drive(rs, func(time.Time) []corev1.Pod {
		return []corev1.Pod{
			jobPod("krateo-system", "done", corev1.PodSucceeded, t0.Add(time.Minute), "2", "4Gi", nil),
			jobPod("apps", "done-too", corev1.PodSucceeded, t0.Add(time.Minute), "2", "4Gi", map[string]string{CompositionIDLabel: "web-a"}),
		}
	}, nil)
	for _, c := range closed {
		if c.Observed[MetricCPU] != 0 || c.Observed[MetricMemory] != 0 || attributed(c, MetricCPU) != 0 {
			t.Errorf("window %s: observed %v attributed %g, want nothing", c.Start.Format("15:04"), c.Observed, attributed(c, MetricCPU))
		}
	}
}

// An unlabelled pod in a tenant namespace belongs to no composition: it stays in the observed
// total and in no attributed row, so the unattributed check keeps firing for it. Planted control
// that the single definition cannot silence the signal.
func TestUnlabelledTenantPodStillRaisesTheUnattributedSignal(t *testing.T) {
	rs := tenantResolver("parent-a", "web-a")
	closed, _ := drive(rs, func(time.Time) []corev1.Pod {
		return []corev1.Pod{
			jobPod("krateo-system", "platform", corev1.PodRunning, t0.Add(-time.Hour), "250m", "256Mi", nil),
			jobPod("apps", "stray", corev1.PodRunning, t0.Add(-time.Hour), "500m", "512Mi", nil),
		}
	}, nil)
	for _, c := range closed {
		if d := c.Observed[MetricCPU] - attributed(c, MetricCPU); math.Abs(d-0.5) > 1e-9 {
			t.Errorf("window %s: unattributed cpu %g, want 0.5", c.Start.Format("15:04"), d)
		}
		if d := c.Observed[MetricMemory] - attributed(c, MetricMemory); math.Abs(d-0.5) > 1e-9 {
			t.Errorf("window %s: unattributed memory %g, want 0.5", c.Start.Format("15:04"), d)
		}
	}
}

func TestObservedBalancesForAPVCCreatedBetweenPolls(t *testing.T) {
	rs := tenantResolver("parent-a", "web-a")
	created := metav1.NewTime(t0.Add(3*time.Minute + 25*time.Second))
	sc := "fast"
	pvc := corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Namespace: "apps", Name: "data", Labels: map[string]string{CompositionIDLabel: "web-a"}, CreationTimestamp: created},
		Spec:       corev1.PersistentVolumeClaimSpec{StorageClassName: &sc},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound, Capacity: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("10Gi")}},
	}
	closed, _ := drive(rs, func(time.Time) []corev1.Pod { return nil }, []corev1.PersistentVolumeClaim{pvc})
	requireBalanced(t, "a", closed, 1e-12)
}

func TestObservedBalancesForRandomStartsAcrossWindowBoundaries(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for n := 0; n < 300; n++ {
		rs := tenantResolver("parent-a", "web-a")
		type job struct {
			start, end time.Time
			ns         string
			cpu, mem   string
			lbl        map[string]string
		}
		var jobs []job
		for k := 0; k < 1+rng.Intn(4); k++ {
			s := t0.Add(time.Duration(rng.Int63n(int64(11 * time.Minute))))
			j := job{start: s, end: s.Add(time.Duration(rng.Int63n(int64(6 * time.Minute)))), cpu: fmt.Sprintf("%dm", 10+rng.Intn(900)), mem: fmt.Sprintf("%dMi", 8+rng.Intn(900))}
			switch rng.Intn(3) {
			case 0:
				j.ns = []string{"krateo-system", "kyverno", "kube-system"}[rng.Intn(3)]
			default:
				j.ns, j.lbl = "apps", map[string]string{CompositionIDLabel: "web-a"}
			}
			jobs = append(jobs, j)
		}
		closed, _ := drive(rs, func(at time.Time) []corev1.Pod {
			var pods []corev1.Pod
			for i, j := range jobs {
				if at.After(j.start) && at.Before(j.end) {
					pods = append(pods, jobPod(j.ns, fmt.Sprintf("j%d", i), corev1.PodRunning, j.start, j.cpu, j.mem, j.lbl))
				}
			}
			return pods
		}, nil)
		requireBalanced(t, fmt.Sprintf("run %d", n), closed, 1e-12)
		if t.Failed() {
			return
		}
	}
}
