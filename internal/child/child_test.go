package child_test

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// fakeChildAPI is a child API server holding Secrets in memory (get, create, update).
func fakeChildAPI(t *testing.T, wantToken string) (*httptest.Server, map[string]*corev1.Secret) {
	t.Helper()
	var mu sync.Mutex
	store := map[string]*corev1.Secret{
		"openstack/keystone-keystone-admin": {ObjectMeta: metav1.ObjectMeta{Name: "keystone-keystone-admin", Namespace: "openstack"},
			Data: map[string][]byte{"OS_USERNAME": []byte("admin"), "OS_PASSWORD": []byte("pw")}},
	}
	status := func(w http.ResponseWriter, code int, reason metav1.StatusReason) {
		w.WriteHeader(code)
		_ = json.NewEncoder(w).Encode(metav1.Status{TypeMeta: metav1.TypeMeta{Kind: "Status", APIVersion: "v1"}, Status: "Failure", Reason: reason, Code: int32(code)})
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		defer mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+wantToken {
			status(w, http.StatusUnauthorized, metav1.StatusReasonUnauthorized)
			return
		}
		rest, ok := strings.CutPrefix(r.URL.Path, "/api/v1/namespaces/")
		if !ok {
			status(w, http.StatusNotFound, metav1.StatusReasonNotFound)
			return
		}
		parts := strings.Split(rest, "/") // ns, secrets[, name]
		ns := parts[0]
		switch {
		case r.Method == http.MethodGet && len(parts) == 3:
			s, ok := store[ns+"/"+parts[2]]
			if !ok {
				status(w, http.StatusNotFound, metav1.StatusReasonNotFound)
				return
			}
			_ = json.NewEncoder(w).Encode(s)
		case r.Method == http.MethodPost && len(parts) == 2:
			var s corev1.Secret
			_ = json.NewDecoder(r.Body).Decode(&s)
			if _, ok := store[ns+"/"+s.Name]; ok {
				status(w, http.StatusConflict, metav1.StatusReasonAlreadyExists)
				return
			}
			store[ns+"/"+s.Name] = &s
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(s)
		case r.Method == http.MethodPut && len(parts) == 3:
			var s corev1.Secret
			_ = json.NewDecoder(r.Body).Decode(&s)
			store[ns+"/"+parts[2]] = &s
			_ = json.NewEncoder(w).Encode(s)
		default:
			status(w, http.StatusMethodNotAllowed, metav1.StatusReasonMethodNotAllowed)
		}
	}))
	return srv, store
}

// kubeconfig is shaped like the vcluster one: server https://localhost:8443, embedded CA.
func kubeconfig(t *testing.T, srv *httptest.Server, token string) []byte {
	t.Helper()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
	cfg := clientcmdapi.NewConfig()
	cfg.Clusters["kubernetes"] = &clientcmdapi.Cluster{Server: "https://localhost:8443", CertificateAuthorityData: ca}
	cfg.AuthInfos["admin"] = &clientcmdapi.AuthInfo{Token: token}
	cfg.Contexts["ctx"] = &clientcmdapi.Context{Cluster: "kubernetes", AuthInfo: "admin"}
	cfg.CurrentContext = "ctx"
	b, err := clientcmd.Write(*cfg)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func opener(srv *httptest.Server, secrets ...*corev1.Secret) *child.KubeconfigOpener {
	b := fake.NewClientBuilder()
	for _, s := range secrets {
		b = b.WithObjects(s)
	}
	return &child.KubeconfigOpener{
		Parent: b.Build(), KubeconfigSecretPrefix: "vc-", KubeconfigKey: "config", Timeout: 5 * time.Second,
		// httptest's certificate is for example.com / 127.0.0.1; the real one is checked for
		// <vcluster>.<namespace> (discovery.Child.APIServer).
		HostOverride: func(discovery.Child) (string, string) { return srv.URL, "example.com" },
	}
}

func kcSecret(data []byte) *corev1.Secret {
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "vc-acme", Namespace: "alice"}, Data: map[string][]byte{"config": data}}
}

var ch = discovery.Child{Tenant: "alice", HostNamespace: "alice", VCluster: "acme"}

func TestSessionReadsSecrets(t *testing.T) {
	srv, _ := fakeChildAPI(t, "tok")
	defer srv.Close()
	s, err := opener(srv, kcSecret(kubeconfig(t, srv, "tok"))).Open(context.Background(), ch)
	if err != nil {
		t.Fatal(err)
	}
	data, _, err := s.GetSecret(context.Background(), "openstack", "keystone-keystone-admin")
	if err != nil || string(data["OS_PASSWORD"]) != "pw" {
		t.Fatalf("openrc not read: %v %v", data, err)
	}
	if _, _, err := s.GetSecret(context.Background(), "openstack", "krateo-usage-reader"); !errors.Is(err, child.ErrSecretMissing) {
		t.Fatalf("want ErrSecretMissing, got %v", err)
	}
}

func TestOpenFailureReasons(t *testing.T) {
	srv, _ := fakeChildAPI(t, "tok")
	defer srv.Close()
	if _, err := opener(srv).Open(context.Background(), ch); !errors.Is(err, child.ErrKubeconfigMissing) {
		t.Errorf("no kubeconfig Secret: want ErrKubeconfigMissing, got %v", err)
	}
	if _, err := opener(srv, kcSecret(nil)).Open(context.Background(), ch); !errors.Is(err, child.ErrKubeconfigMissing) {
		t.Errorf("empty kubeconfig: want ErrKubeconfigMissing, got %v", err)
	}
	s, err := opener(srv, kcSecret(kubeconfig(t, srv, "wrong"))).Open(context.Background(), ch)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GetSecret(context.Background(), "openstack", "keystone-keystone-admin"); !errors.Is(err, child.ErrChildUnreachable) {
		t.Errorf("refused credential: want ErrChildUnreachable, got %v", err)
	}
	down, _ := fakeChildAPI(t, "tok")
	kc := kubeconfig(t, down, "tok")
	down.Close()
	s, err = opener(down, kcSecret(kc)).Open(context.Background(), ch)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.GetSecret(context.Background(), "openstack", "keystone-keystone-admin"); !errors.Is(err, child.ErrChildUnreachable) {
		t.Errorf("child down: want ErrChildUnreachable, got %v", err)
	}
}
