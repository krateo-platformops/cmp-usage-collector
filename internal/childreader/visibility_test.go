package childreader

import (
	"context"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynfake "k8s.io/client-go/dynamic/fake"
	kubefake "k8s.io/client-go/kubernetes/fake"
)

func gauge(t *testing.T, v *prometheus.GaugeVec, label string) float64 {
	t.Helper()
	var m dto.Metric
	if err := v.WithLabelValues(label).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

func TestAChildThatStartsToServePodMetricsIsSeen(t *testing.T) {
	e := newEnv(t)
	api := e.addChild("uid-1", "alice")
	api.pods = []corev1.Pod{pod("apps", "busy", nil, "100m", "1Gi", t0.Add(-time.Hour))}
	e.r.Step(context.Background())
	e.r.Wait()
	if got := gauge(t, e.r.Metrics.visible, visibleNone); got != 1 {
		t.Fatalf("before: none = %v", got)
	}
	api.metricsOn = true
	api.usage = map[string]PodUsage{"apps/busy": {CPU: map[string]float64{"main": 0.7}, MemGiB: map[string]float64{"main": 0.5}}}
	for i := 0; i < 12; i++ {
		e.minute()
	}
	if got := gauge(t, e.r.Metrics.visible, visibleAll); got != 1 {
		t.Fatalf("after: all = %v", got)
	}
	found := false
	for _, u := range usageBy(e, MetricCPU) {
		found = found || (u.Tags["basis"] == BasisMax && near(u.Quantity, 0.7))
	}
	if !found {
		t.Errorf("no window counted on use: %v", keys(usageBy(e, MetricCPU)))
	}
}

func TestUseFigureVisibilityPerChild(t *testing.T) {
	e := newEnv(t)
	old := t0.Add(-time.Hour)
	one := PodUsage{CPU: map[string]float64{"main": 0.1}, MemGiB: map[string]float64{"main": 0.1}}
	for tenant, usage := range map[string]map[string]PodUsage{
		"all": {"apps/a": one, "apps/b": one}, "some": {"apps/a": one}, "none": {},
	} {
		api := e.addChild("uid-"+tenant, tenant)
		api.metricsOn, api.usage = true, usage
		api.pods = []corev1.Pod{pod("apps", "a", nil, "1", "1Gi", old), pod("apps", "b", nil, "1", "1Gi", old)}
	}
	// a child with nothing running is in no state
	e.addChild("uid-idle", "idle").metricsOn = true
	e.r.Step(context.Background())
	e.r.Wait()
	for _, s := range []string{visibleAll, visibleSome, visibleNone} {
		if got := gauge(t, e.r.Metrics.visible, s); got != 1 {
			t.Errorf("%s = %v, want 1", s, got)
		}
	}
}



func TestMetricsAreAskedPastTheDiscoveryCache(t *testing.T) {
	cs := kubefake.NewSimpleClientset()
	comps := &metav1.APIResourceList{GroupVersion: "composition.krateo.io/v1", APIResources: []metav1.APIResource{{Name: "webapps", Kind: "WebApp", Verbs: []string{"list"}}}}
	cs.Resources = []*metav1.APIResourceList{comps}
	g := func(gr, v, r string) schema.GroupVersionResource {
		return schema.GroupVersionResource{Group: gr, Version: v, Resource: r}
	}
	dyn := dynfake.NewSimpleDynamicClientWithCustomListKinds(runtime.NewScheme(), map[schema.GroupVersionResource]string{
		g(CompositionGroup, "v1", "webapps"): "WebAppList", g("metrics.k8s.io", "v1beta1", "pods"): "PodMetricsList"})
	k := NewKubeChild(cs, dyn, cs.Discovery())
	ctx := context.Background()
	if _, err := k.Compositions(ctx); err != nil { // fills the discovery cache
		t.Fatal(err)
	}
	if k.MetricsServed(ctx) {
		t.Fatal("not served yet")
	}
	cs.Resources = []*metav1.APIResourceList{comps, {GroupVersion: "metrics.k8s.io/v1beta1", APIResources: []metav1.APIResource{{Name: "pods", Kind: "PodMetrics", Verbs: []string{"list"}}}}}
	if !k.MetricsServed(ctx) {
		t.Fatal("served now")
	}
}
