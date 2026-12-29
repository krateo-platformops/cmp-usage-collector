package childreader

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// figureServer is a child's API server, reduced to what the reader asks. Its figure service answers mode: a quantity of CPU used by
// apps/p (with as much memory in GiB), or "hang". asked counts the requests that reach the figure service.
type figureServer struct {
	*httptest.Server
	asked atomic.Int64
}

func newFigureServer(t *testing.T, mode, limit string) *figureServer {
	t.Helper()
	f := &figureServer{}
	stop := make(chan struct{})
	p := pod("apps", "p", nil, "100m", "1Gi", t0.Add(-time.Hour))
	if limit != "" {
		p.Spec.Containers[0].Resources.Limits = corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(limit)}
	}
	f.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body any
		switch {
		case strings.HasPrefix(r.URL.Path, "/apis/metrics.k8s.io"):
			f.asked.Add(1)
			if mode == "hang" {
				select {
				case <-stop:
				case <-r.Context().Done():
				}
				return
			}
			if strings.HasSuffix(r.URL.Path, "/pods") {
				body = map[string]any{"apiVersion": "metrics.k8s.io/v1beta1", "kind": "PodMetricsList", "items": []any{map[string]any{
					"apiVersion": "metrics.k8s.io/v1beta1", "kind": "PodMetrics", "metadata": map[string]any{"name": "p", "namespace": "apps"},
					"containers": []any{map[string]any{"name": "main", "usage": map[string]any{"cpu": mode, "memory": mode + "Gi"}}}}}}
			} else {
				body = metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList", APIVersion: "v1"}, GroupVersion: "metrics.k8s.io/v1beta1",
					APIResources: []metav1.APIResource{{Name: "pods", Kind: "PodMetrics", Namespaced: true, Verbs: []string{"get", "list"}}}}
			}
		case r.URL.Path == "/api":
			body = metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions"}, Versions: []string{"v1"}}
		case r.URL.Path == "/apis":
			body = metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}}
		case r.URL.Path == "/api/v1/pods":
			body = corev1.PodList{TypeMeta: metav1.TypeMeta{Kind: "PodList", APIVersion: "v1"}, Items: []corev1.Pod{p}}
		case r.URL.Path == "/api/v1/persistentvolumeclaims":
			body = corev1.PersistentVolumeClaimList{TypeMeta: metav1.TypeMeta{Kind: "PersistentVolumeClaimList", APIVersion: "v1"}}
		default:
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(body)
	}))
	t.Cleanup(func() { close(stop); f.Close() })
	return f
}

// window runs one window of a child whose API is f, and returns its CPU row.
func useWindow(t *testing.T, f *figureServer, use string) (quantity float64, basis string, e *env) {
	t.Helper()
	e = newEnv(t)
	e.r.Cfg.UseFigures = use
	e.r.Cfg.UseCeiling = Ceiling{CPU: 2, MemGiB: 4}
	e.addChild("uid-1", "alice")
	e.parent.secrets["tenant-alice/uid-1-reader"] = []byte(fmt.Sprintf("apiVersion: v1\nkind: Config\ncurrent-context: c\nclusters: [{name: c, cluster: {server: %q}}]\nusers: [{name: u, user: {token: x}}]\ncontexts: [{name: c, context: {cluster: c, user: u}}]\n", f.URL))
	e.r.Open = KubeOpener{Timeout: 300 * time.Millisecond}
	runWindow(e)
	for _, u := range usageBy(e, MetricCPU) {
		if u.WindowStart.Equal(t0) {
			return u.Quantity, u.Tags["basis"], e
		}
	}
	t.Fatal("no row")
	return 0, "", nil
}

func TestUseFiguresSwitch(t *testing.T) {
	for _, c := range []struct {
		use, figure string
		quantity    float64
		basis       string
		above       float64
	}{
		{UseOff, "700m", 0.1, BasisRequests, 0},
		{UseOff, "10m", 0.1, BasisRequests, 0},
		{UseReport, "700m", 0.1, BasisRequests, 0.6},
		{UseReport, "10m", 0.1, BasisRequests, 0},
		{UseBill, "700m", 0.7, BasisMax, 0.6},
		{UseBill, "10m", 0.1, BasisMax, 0},
		// a figure service answering zero never takes anything off the request
		{UseBill, "0", 0.1, BasisMax, 0},
		// a figure service that hangs: nothing has a figure and the row says so, never less than the request
		{UseBill, "hang", 0.1, BasisNone, 0},
		// a figure service answering far too much: without a limit the container counts at most the platform's ceiling
		{UseBill, "100000", 2, BasisMax, 1.9},
		{UseReport, "100000", 0.1, BasisRequests, 1.9},
		// exactly the ceiling is counted whole, a little more is cut to it
		{UseBill, "2000m", 2, BasisMax, 1.9},
		{UseBill, "2001m", 2, BasisMax, 1.9},
		{UseOff, "100000", 0.1, BasisRequests, 0},
		{UseOff, "hang", 0.1, BasisRequests, 0},
	} {
		t.Run(c.use+" "+c.figure, func(t *testing.T) {
			f := newFigureServer(t, c.figure, "")
			q, basis, e := useWindow(t, f, c.use)
			if !near(q, c.quantity) || basis != c.basis {
				t.Errorf("billed %v on %q, want %v on %q", q, basis, c.quantity, c.basis)
			}
			if asked := f.asked.Load(); (c.use == UseOff) != (asked == 0) {
				t.Errorf("use %q: %d requests reached the figure service", c.use, asked)
			}
			if c.use != UseOff && c.figure != "hang" {
				if got := gauge2(t, e, "alice", "cpu"); !near(got, c.above) {
					t.Errorf("above requests %v, want %v", got, c.above)
				}
			}
		})
	}
}

func gauge2(t *testing.T, e *env, tenant, resource string) float64 {
	t.Helper()
	var m dto.Metric
	if err := e.r.Metrics.above.WithLabelValues(tenant, resource).Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetGauge().GetValue()
}

func TestACeilingPerContainer(t *testing.T) {
	for name, c := range map[string]struct {
		figure, limit string
		billed, cut   float64
	}{
		"with a limit, the limit":                {"100000", "1", 1, 99999},
		"with a limit above the ceiling":         {"100000", "3", 3, 99997},
		"without one, the ceiling":               {"100000", "", 2, 99998},
		"exactly the ceiling is not cut":         {"2000m", "", 2, 0},
		"a limit below the figure and a request": {"700m", "100m", 0.1, 0.6},
	} {
		t.Run(name, func(t *testing.T) {
			q, _, e := useWindow(t, newFigureServer(t, c.figure, c.limit), UseBill)
			var m dto.Metric
			if err := e.r.Metrics.cut.WithLabelValues("alice", "cpu").Write(&m); err != nil {
				t.Fatal(err)
			}
			if !near(q, c.billed) || !near(m.GetGauge().GetValue(), c.cut) {
				t.Errorf("billed %v cut %v, want %v %v", q, m.GetGauge().GetValue(), c.billed, c.cut)
			}
		})
	}
}

func TestBillingUseNeedsTheCeiling(t *testing.T) {
	for in, ok := range map[[2]string]bool{{"2", "4Gi"}: true, {"", ""}: false, {"2", ""}: false, {"0", "4Gi"}: false, {"x", "4Gi"}: false} {
		if _, err := ParseCeiling(in[0], in[1], true); (err == nil) != ok {
			t.Errorf("%v: %v", in, err)
		}
	}
	if c, err := ParseCeiling("", "", false); err != nil || c != (Ceiling{}) {
		t.Errorf("not required: %v %v", c, err)
	}
}
