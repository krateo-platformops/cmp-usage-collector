package hostmeter

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const summaryJSON = `{"pods":[{"podRef":{"name":"p","namespace":"ns"},"containers":[{"name":"c","startTime":"2026-12-05T10:00:00Z","cpu":{"usageCoreNanoSeconds":42},"memory":{"workingSetBytes":7}}]}]}`

func nodeAt(t *testing.T, srv *httptest.Server) *corev1.Node {
	t.Helper()
	host, port, _ := net.SplitHostPort(srv.Listener.Addr().String())
	p, _ := strconv.Atoi(port)
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "n1"}}
	n.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeHostName, Address: "n1"}, {Type: corev1.NodeInternalIP, Address: host}}
	n.Status.DaemonEndpoints.KubeletEndpoint.Port = int32(p)
	return n
}

func TestKubeletURLIsTheInternalIPNotTheProxy(t *testing.T) {
	n := &corev1.Node{}
	n.Status.Addresses = []corev1.NodeAddress{{Type: corev1.NodeExternalIP, Address: "9.9.9.9"}, {Type: corev1.NodeInternalIP, Address: "10.0.0.5"}}
	if u, err := kubeletURL(n); err != nil || u != "https://10.0.0.5:10250/stats/summary" {
		t.Fatalf("%q %v", u, err)
	}
	if _, err := kubeletURL(&corev1.Node{}); err == nil {
		t.Fatal("a node without an InternalIP must be an error")
	}
}

// The kubelet's serving certificate is verified: a client that does not trust the server's CA
// gets no data (never an insecure fallback); one that trusts it reads the counter.
func TestSummaryVerifiesTheKubeletCertificate(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/stats/summary" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(summaryJSON))
	}))
	defer srv.Close()
	rd := fake.NewClientBuilder().WithObjects(nodeAt(t, srv)).Build()

	untrusting := &Kube{Reader: rd, HTTP: &http.Client{}}
	if _, err := untrusting.Summary(context.Background()); err == nil {
		t.Fatal("an unverifiable kubelet certificate must fail the read")
	}
	trusting := &Kube{Reader: rd, HTTP: srv.Client()}
	got, err := trusting.Summary(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if st := got["ns/p"]["c"]; st.CPUNanos != 42 || st.MemBytes != 7 {
		t.Fatalf("%+v", got)
	}
}
