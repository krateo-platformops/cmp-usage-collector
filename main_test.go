package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// runMain makes the test binary run the program itself, main() and all, so a test sees exactly the wiring the pod runs.
const runMain = "CMP_USAGE_COLLECTOR_TEST_RUN_MAIN"

func TestMain(m *testing.M) {
	if os.Getenv(runMain) == "1" {
		main()
		os.Exit(0)
	}
	os.Exit(m.Run())
}

// fakeAPI serves what the program reads of a cluster with one tenant whose child runs a keystone-api Service.
func fakeAPI() http.Handler {
	ns := corev1.Namespace{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Namespace"},
		ObjectMeta: metav1.ObjectMeta{Name: "alice", ResourceVersion: "1", Labels: map[string]string{discovery.TenantLabel: "true", discovery.TenantUserLabel: "alice"}}}
	svc := corev1.Service{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{Name: "keystone-api-synced", Namespace: "alice", ResourceVersion: "1",
			Labels:      map[string]string{discovery.ManagedByLabel: "child"},
			Annotations: map[string]string{discovery.ObjectNameAnnot: "keystone-api", discovery.ObjectNamespaceAnnot: "openstack"}}}
	reply := func(w http.ResponseWriter, code int, body any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(body)
	}
	status := func(w http.ResponseWriter, code int, reason metav1.StatusReason) {
		reply(w, code, metav1.Status{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Status"}, Status: metav1.StatusFailure, Code: int32(code), Reason: reason})
	}
	res := func(name, kind string, namespaced bool) metav1.APIResource {
		return metav1.APIResource{Name: name, Kind: kind, Namespaced: namespaced, Verbs: metav1.Verbs{"get", "list", "watch"}}
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		var list any
		switch r.URL.Path {
		case "/api":
			reply(w, 200, metav1.APIVersions{TypeMeta: metav1.TypeMeta{Kind: "APIVersions"}, Versions: []string{"v1"}})
			return
		case "/apis":
			reply(w, 200, metav1.APIGroupList{TypeMeta: metav1.TypeMeta{Kind: "APIGroupList", APIVersion: "v1"}})
			return
		case "/api/v1":
			reply(w, 200, metav1.APIResourceList{TypeMeta: metav1.TypeMeta{Kind: "APIResourceList"}, GroupVersion: "v1",
				APIResources: []metav1.APIResource{res("namespaces", "Namespace", false), res("services", "Service", true), res("secrets", "Secret", true)}})
			return
		case "/api/v1/namespaces":
			list = corev1.NamespaceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "NamespaceList"}, ListMeta: metav1.ListMeta{ResourceVersion: "1"}, Items: []corev1.Namespace{ns}}
		case "/api/v1/services":
			list = corev1.ServiceList{TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ServiceList"}, ListMeta: metav1.ListMeta{ResourceVersion: "1"}, Items: []corev1.Service{svc}}
		default:
			status(w, 404, metav1.StatusReasonNotFound)
			return
		}
		switch {
		case q.Get("sendInitialEvents") == "true": // no streaming lists here: the client falls back to a list
			status(w, 422, metav1.StatusReasonInvalid)
		case q.Get("watch") == "true":
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		default:
			reply(w, 200, list)
		}
	})
}

type output struct {
	mu sync.Mutex
	b  strings.Builder
}

func (o *output) Write(p []byte) (int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.Write(p)
}

func (o *output) String() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	return o.b.String()
}

// The program, started as the pod starts it with health on, writes health rows and stays up.
func TestProgramWithHealthWritesRows(t *testing.T) {
	api := httptest.NewServer(fakeAPI())
	defer api.Close()
	inserted := make(chan string, 100)
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query().Get("query")
		body, _ := io.ReadAll(r.Body)
		switch {
		case strings.HasPrefix(query, "SELECT count() FROM system.columns"):
			_, _ = w.Write([]byte("0\n"))
		case strings.HasPrefix(query, "INSERT INTO cmp.health_records"):
			select {
			case inserted <- string(body):
			default:
			}
		}
	}))
	defer ch.Close()
	showback := httptest.NewServer(http.NotFoundHandler())
	defer showback.Close()

	kubeconfig := filepath.Join(t.TempDir(), "kubeconfig")
	if err := os.WriteFile(kubeconfig, []byte("apiVersion: v1\nkind: Config\ncurrent-context: t\n"+
		"clusters: [{name: t, cluster: {server: \""+api.URL+"\"}}]\n"+
		"users: [{name: t, user: {}}]\ncontexts: [{name: t, context: {cluster: t, user: t}}]\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	out := &output{}
	cmd := exec.Command(os.Args[0])
	cmd.Stdout, cmd.Stderr = out, out
	cmd.Env = []string{runMain + "=1", "KUBECONFIG=" + kubeconfig, "HOME=" + t.TempDir(), "POD_NAMESPACE=krateo-system",
		e("SHOWBACK_URL") + "=" + showback.URL, e("SHOWBACK_TOKEN_FILE") + "=", e("READER_STORE_NAMESPACE") + "=readers",
		e("CONCURRENCY") + "=3", e("FILL_MAX_AGE") + "=48h", e("DELETED_SERVERS_KEPT") + "=24h",
		e("HEALTH") + "=true", e("HEALTH_INTERVAL") + "=10s", e("HEALTH_TICK") + "=1s",
		e("HEALTH_CLICKHOUSE_URL") + "=" + ch.URL, e("HEALTH_CLICKHOUSE_DATABASE") + "=cmp",
		e("HEALTH_CLICKHOUSE_USERNAME") + "=usage_collector", e("HEALTH_CLICKHOUSE_PASSWORD") + "=not-a-secret"}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()

	select {
	case rows := <-inserted:
		for _, want := range []string{`"tenant":"alice"`, `"component":"identity"`, `"component":"_service"`} {
			if !strings.Contains(rows, want) {
				t.Errorf("inserted rows lack %s: %s", want, rows)
			}
		}
	case err := <-exited:
		t.Fatalf("the program ended before it wrote a health row: %v\n%s", err, out)
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		<-exited
		t.Fatalf("no health row within 60s\n%s", out)
	}

	// The settings reach the loop, not only the check at the start.
	for _, want := range []string{`"concurrency":3`, `"fillMaxAge":"48h0m0s"`, `"deletedServersKept":"24h0m0s"`} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("the log of the start lacks %s\n%s", want, out)
		}
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("shutdown: %v\n%s", err, out)
		}
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		t.Fatalf("still running 60s after SIGTERM\n%s", out)
	}
}

func TestResourceRecordSettings(t *testing.T) {
	rr, err := resourceRecords(true, 300, "owner, cost.center", "krateo-system/cmp-tag-properties/keys")
	if err != nil || len(rr.MetadataKeys) != 2 || rr.Published == nil || rr.Published.Key != "keys" {
		t.Fatalf("%+v %v", rr, err)
	}
	for _, c := range []struct {
		most            int
		keys, published string
	}{{0, "", ""}, {5001, "", ""}, {300, "bad key", ""}, {300, "composition_id", ""}, {300, "", "only/two"}, {300, "", "a//c"}} {
		if _, err := resourceRecords(true, c.most, c.keys, c.published); err == nil {
			t.Errorf("accepted: %+v", c)
		}
	}
}
