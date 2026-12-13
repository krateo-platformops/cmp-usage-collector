package childimages

import (
	"context"
	"encoding/json"
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/clientcmd"
	clientcmdapi "k8s.io/client-go/tools/clientcmd/api"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	disc "github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// fakeChild serves just enough of a child API server: discovery of one composition group with
// two versions, and the lists. It records every request with its bearer token.
type fakeChild struct {
	srv   *httptest.Server
	mu    sync.Mutex
	seen  []string
	auths map[string]bool
	token string
	items map[string][]map[string]any // version -> composition objects
}

func newFakeChild(t *testing.T, token string, items map[string][]map[string]any) *fakeChild {
	f := &fakeChild{token: token, items: items, auths: map[string]bool{}}
	mux := http.NewServeMux()
	write := func(w http.ResponseWriter, v any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(v)
	}
	mux.HandleFunc("/apis", func(w http.ResponseWriter, _ *http.Request) {
		write(w, map[string]any{"kind": "APIGroupList", "apiVersion": "v1", "groups": []any{
			map[string]any{"name": "composition.krateo.io", "versions": []any{
				map[string]any{"groupVersion": "composition.krateo.io/v1-0-0", "version": "v1-0-0"},
				map[string]any{"groupVersion": "composition.krateo.io/v1-1-0", "version": "v1-1-0"}},
				"preferredVersion": map[string]any{"groupVersion": "composition.krateo.io/v1-0-0", "version": "v1-0-0"}},
		}})
	})
	for _, v := range []string{"v1-0-0", "v1-1-0"} {
		v := v
		mux.HandleFunc("/apis/composition.krateo.io/"+v, func(w http.ResponseWriter, _ *http.Request) {
			write(w, map[string]any{"kind": "APIResourceList", "apiVersion": "v1", "groupVersion": "composition.krateo.io/" + v,
				"resources": []any{
					map[string]any{"name": "webapps", "kind": "WebApp", "namespaced": true, "verbs": []any{"get", "list"}},
					map[string]any{"name": "webapps/status", "kind": "WebApp", "namespaced": true, "verbs": []any{"get"}},
					map[string]any{"name": "secretthings", "kind": "SecretThing", "namespaced": true, "verbs": []any{"get", "list"}},
				}})
		})
		mux.HandleFunc("/apis/composition.krateo.io/"+v+"/webapps", func(w http.ResponseWriter, _ *http.Request) {
			write(w, map[string]any{"kind": "WebAppList", "apiVersion": "composition.krateo.io/" + v, "metadata": map[string]any{}, "items": f.items[v]})
		})
		mux.HandleFunc("/apis/composition.krateo.io/"+v+"/secretthings", func(w http.ResponseWriter, _ *http.Request) {
			f.mu.Lock()
			f.seen = append(f.seen, "secretthings")
			f.mu.Unlock()
			write(w, map[string]any{"kind": "SecretThingList", "apiVersion": "composition.krateo.io/" + v, "items": []any{}})
		})
	}
	f.srv = httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		f.auths[r.Header.Get("Authorization")] = true
		f.mu.Unlock()
		if r.Header.Get("Authorization") != "Bearer "+f.token {
			http.Error(w, `{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"Unauthorized","code":401}`, 401)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func obj(uid, kind string, status map[string]any) map[string]any {
	return map[string]any{"apiVersion": "composition.krateo.io/v1-0-0", "kind": kind,
		"metadata": map[string]any{"name": uid, "namespace": "default", "uid": uid}, "status": status}
}

func (f *fakeChild) reader(t *testing.T, secret *corev1.Secret) *Reader {
	t.Helper()
	u := strings.TrimPrefix(f.srv.URL, "https://")
	_ = u
	var objs []corev1.Secret
	if secret != nil {
		objs = append(objs, *secret)
	}
	b := fake.NewClientBuilder()
	for i := range objs {
		b = b.WithObjects(&objs[i])
	}
	return &Reader{Parent: b.Build(), HostOverride: func(disc.Child) (string, string) { return f.srv.URL, "127.0.0.1" }}
}

func kubeconfig(f *fakeChild, mutate func(cl *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo)) []byte {
	cl := &clientcmdapi.Cluster{Server: "https://vc.t-alice.svc:443",
		CertificateAuthorityData: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: f.srv.Certificate().Raw})}
	au := &clientcmdapi.AuthInfo{Token: f.token}
	if mutate != nil {
		mutate(cl, au)
	}
	kc := clientcmdapi.NewConfig()
	kc.Clusters["c"], kc.AuthInfos["u"] = cl, au
	kc.Contexts["x"] = &clientcmdapi.Context{Cluster: "c", AuthInfo: "u"}
	kc.CurrentContext = "x"
	raw, err := clientcmd.Write(*kc)
	if err != nil {
		panic(err)
	}
	return raw
}

func readerSecret(f *fakeChild, token string) *corev1.Secret {
	raw := kubeconfig(f, func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) { au.Token = token })
	return &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: DefaultSecretName, Namespace: "t-alice"}, Data: map[string][]byte{"config": raw}}
}

var child = disc.Child{Tenant: "alice", HostNamespace: "t-alice", VCluster: "vc"}

func running(ids ...string) map[string]any {
	var l []any
	for _, id := range ids {
		l = append(l, id)
	}
	return map[string]any{"runningImages": l}
}

func TestReadsOnlyTheRequestedKindsWithTheReaderToken(t *testing.T) {
	f := newFakeChild(t, "reader-token", map[string][]map[string]any{
		"v1-0-0": {obj("u1", "WebApp", running("r/a@sha256:1"))},
	})
	r := f.reader(t, readerSecret(f, "reader-token"))
	got, err := r.Compositions(context.Background(), child, map[string]struct{}{"WebApp": {}})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].UID != "u1" || !got[0].HasField || len(got[0].ImageIDs) != 1 || got[0].Kind != "WebApp" {
		t.Fatalf("got %+v", got)
	}
	for _, s := range f.seen {
		if s == "secretthings" {
			t.Fatal("a Kind that was not requested was listed")
		}
	}
	if len(f.auths) != 1 || !f.auths["Bearer reader-token"] {
		t.Fatalf("requests carried %v", f.auths)
	}
}

func TestVersionsAreUnionedByUIDAndStaleIsSticky(t *testing.T) {
	stale := running("r/a@sha256:2")
	stale["unrefreshedFields"] = []any{"status.runningImages"}
	f := newFakeChild(t, "tok", map[string][]map[string]any{
		"v1-0-0": {obj("u1", "WebApp", running("r/a@sha256:1")), obj("u2", "WebApp", map[string]any{})},
		"v1-1-0": {obj("u1", "WebApp", stale)},
	})
	got, err := f.reader(t, readerSecret(f, "tok")).Compositions(context.Background(), child, map[string]struct{}{"WebApp": {}})
	if err != nil {
		t.Fatal(err)
	}
	by := map[string]Composition{}
	for _, c := range got {
		by[c.UID] = c
	}
	if len(got) != 2 || len(by["u1"].ImageIDs) != 2 || !by["u1"].Stale {
		t.Fatalf("u1 = %+v", by["u1"])
	}
	if by["u2"].HasField || by["u2"].Stale {
		t.Fatalf("an absent field is no information: %+v", by["u2"])
	}
}

func TestMissingOrRefusedReaderSecret(t *testing.T) {
	f := newFakeChild(t, "tok", nil)
	if _, err := f.reader(t, nil).Compositions(context.Background(), child, nil); !errors.Is(err, ErrReaderMissing) {
		t.Fatalf("missing secret: %v", err)
	}
	s := readerSecret(f, "tok")
	delete(s.Data, "config")
	if _, err := f.reader(t, s).Compositions(context.Background(), child, nil); !errors.Is(err, ErrReaderMissing) {
		t.Fatalf("no config key: %v", err)
	}
	// A token the child refuses is "child unreadable", never a fallback to anything else.
	if _, err := f.reader(t, readerSecret(f, "wrong")).Compositions(context.Background(), child, map[string]struct{}{"WebApp": {}}); !errors.Is(err, ErrChildUnreadable) {
		t.Fatalf("refused token: %v", err)
	}
}

func TestHostileKubeconfigsAreRefusedBeforeAnyRequest(t *testing.T) {
	f := newFakeChild(t, "tok", nil)
	cases := map[string]func(*clientcmdapi.Cluster, *clientcmdapi.AuthInfo){
		"exec plugin": func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) {
			au.Exec = &clientcmdapi.ExecConfig{Command: "/bin/sh", Args: []string{"-c", "id"}, APIVersion: "client.authentication.k8s.io/v1"}
		},
		"auth provider": func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) {
			au.AuthProvider = &clientcmdapi.AuthProviderConfig{Name: "gcp"}
		},
		"client cert file": func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) { au.ClientCertificate = "/etc/x.crt" },
		"client key data":  func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) { au.ClientKeyData = []byte("k") },
		"token file":       func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) { au.TokenFile = "/var/run/secrets/x" },
		"impersonation":    func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) { au.Impersonate = "admin" },
		"no token":         func(_ *clientcmdapi.Cluster, au *clientcmdapi.AuthInfo) { au.Token = "" },
		"CA file":          func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.CertificateAuthority = "/etc/ca.crt" },
		"no CA":            func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.CertificateAuthorityData = nil },
		"insecure":         func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.InsecureSkipTLSVerify = true },
		"proxy":            func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.ProxyURL = "http://evil:3128" },
		"foreign server":   func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.Server = "https://evil.example.com:443" },
		"other namespace":  func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.Server = "https://vc.t-bob.svc:443" },
		"suffix trick": func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) {
			cl.Server = "https://vc.t-alice.svc.evil.com:443"
		},
		"nested host": func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.Server = "https://a.b.t-alice.svc:443" },
		"ip server":   func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.Server = "https://10.0.0.1:443" },
		"plain http":  func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) { cl.Server = "http://vc.t-alice.svc:80" },
		"userinfo in url": func(cl *clientcmdapi.Cluster, _ *clientcmdapi.AuthInfo) {
			cl.Server = "https://x@evil.example.com/@vc.t-alice.svc"
		},
	}
	for name, mut := range cases {
		s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: DefaultSecretName, Namespace: "t-alice"}, Data: map[string][]byte{"config": kubeconfig(f, mut)}}
		_, err := f.reader(t, s).Compositions(context.Background(), child, map[string]struct{}{"WebApp": {}})
		if !errors.Is(err, ErrReaderRefused) {
			t.Errorf("%s: err = %v, want refused", name, err)
		} else if strings.Contains(err.Error(), "tok") && !strings.Contains(err.Error(), "token") {
			t.Errorf("%s: error may carry the credential: %v", name, err)
		}
	}
	if len(f.auths) != 0 {
		t.Fatalf("a refused kubeconfig still produced requests: %v", f.auths)
	}
	// More than one cluster, user or context is refused.
	raw := kubeconfig(f, nil)
	kc, _ := clientcmd.Load(raw)
	kc.Clusters["d"] = kc.Clusters["c"].DeepCopy()
	raw, _ = clientcmd.Write(*kc)
	s := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: DefaultSecretName, Namespace: "t-alice"}, Data: map[string][]byte{"config": raw}}
	if _, err := f.reader(t, s).Compositions(context.Background(), child, nil); !errors.Is(err, ErrReaderRefused) {
		t.Fatalf("two clusters: %v", err)
	}
}

func TestUnrefreshed(t *testing.T) {
	for _, c := range []struct {
		in   []string
		want bool
	}{
		{[]string{"runningImages"}, true},
		{[]string{"status.runningImages"}, true},
		{[]string{".runningImages[0].imageID"}, true},
		{[]string{"runningImages.x"}, true},
		{[]string{"runningImagesOther"}, false},
		{[]string{"conditions"}, false},
		{nil, false},
	} {
		if got := Unrefreshed(c.in, "runningImages"); got != c.want {
			t.Errorf("Unrefreshed(%v) = %v", c.in, got)
		}
	}
}

// The certificate is verified against the host of the server URL exactly as exported: the reader
// sets no server name of its own.
func TestServerNameIsTheURLHostNotRewritten(t *testing.T) {
	f := newFakeChild(t, "tok", nil)
	cfg, err := parseReaderKubeconfig(kubeconfig(f, nil), "t-alice")
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Host != "https://vc.t-alice.svc:443" {
		t.Fatalf("host = %q", cfg.Host)
	}
	if cfg.TLSClientConfig.ServerName != "" || cfg.TLSClientConfig.Insecure {
		t.Fatalf("server name %q insecure %v: the client must verify against the URL host", cfg.TLSClientConfig.ServerName, cfg.TLSClientConfig.Insecure)
	}
	u, _ := url.Parse(cfg.Host)
	if u.Hostname() != "vc.t-alice.svc" {
		t.Fatal(u.Hostname())
	}
}
