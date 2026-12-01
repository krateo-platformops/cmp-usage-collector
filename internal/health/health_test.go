package health

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
)

func find(comps []Component, name string) Component {
	for _, c := range comps {
		if c.Name == name {
			return c
		}
	}
	return Component{}
}

func okProbe(string) (string, string) { return OK, "http 200" }

var std = []Expected{
	{Types: []string{"identity"}, Marker: "keystone-api"},
	{Types: []string{"image"}, Marker: "glance-api"},
	{Types: []string{"volumev3", "block-storage"}, Marker: "cinder-api"},
}

func cat(types ...string) []CatalogService {
	var out []CatalogService
	for _, t := range types {
		out = append(out, CatalogService{Type: t, Endpoints: []Endpoint{{Interface: "internal", URL: "http://" + t + ".openstack:1"}}})
	}
	return out
}

// An expected component the catalog lacks is Critical and drags _service down, although every
// component that answered is OK: the aggregate is over what is expected, not over what answered.
func TestAbsentExpectedComponentIsCriticalAndCounts(t *testing.T) {
	comps := Evaluate(Input{Interface: "internal", Catalog: cat("identity", "volumev3"), Expected: std}, okProbe)
	img := find(comps, "image")
	if img.Status != Critical || !strings.Contains(img.Reason, "glance-api") || !strings.Contains(img.Reason, "absent from the catalog") {
		t.Fatalf("absent image: %+v", img)
	}
	svc := comps[len(comps)-1]
	if svc.Name != ServiceComponent || svc.Status != Critical || svc.Reason != WorstReason {
		t.Fatalf("_service: %+v", svc)
	}
	if find(comps, "identity").Status != OK || find(comps, "volumev3").Status != OK {
		t.Fatalf("answered components: %+v", comps)
	}
	// block-storage satisfies the volumev3|block-storage expectation as well.
	comps = Evaluate(Input{Interface: "internal", Catalog: cat("identity", "image", "block-storage"), Expected: std}, okProbe)
	if comps[len(comps)-1].Status != OK || len(comps) != 4 {
		t.Fatalf("all present: %+v", comps)
	}
}

// An endpoint only on another interface does not satisfy an expectation either.
func TestExpectedNeedsTheConfiguredInterface(t *testing.T) {
	c := cat("identity", "image", "volumev3")
	c[1].Endpoints[0].Interface = "public"
	comps := Evaluate(Input{Interface: "internal", Catalog: c, Expected: std}, okProbe)
	if find(comps, "image").Status != Critical || comps[len(comps)-1].Status != Critical {
		t.Fatalf("%+v", comps)
	}
}

// No catalog (Keystone down, reader refused, child down): identity is probed at the auth URL
// (the emitter's fallback) and every other expected component is Unknown, never missing.
func TestCatalogUnavailable(t *testing.T) {
	probed := ""
	comps := Evaluate(Input{Interface: "internal", CatalogErr: "Keystone: HTTP 503", AuthURL: "http://keystone-api.openstack:5000/v3", Expected: std},
		func(u string) (string, string) { probed = u; return Critical, "http 503" })
	if probed != "http://keystone-api.openstack:5000/v3" || find(comps, "identity").Status != Critical {
		t.Fatalf("identity: %q %+v", probed, comps)
	}
	for _, n := range []string{"image", "volumev3"} {
		if c := find(comps, n); c.Status != Unknown || !strings.Contains(c.Reason, "catalog unavailable: Keystone: HTTP 503") {
			t.Fatalf("%s: %+v", n, c)
		}
	}
	if comps[len(comps)-1].Status != Critical {
		t.Fatalf("_service: %+v", comps)
	}
	// Without even an auth URL (the child is unreachable): every expected component Unknown.
	comps = Evaluate(Input{Interface: "internal", CatalogErr: "child API: down", Expected: std}, okProbe)
	if len(comps) != 4 || comps[3].Status != Unknown || find(comps, "identity").Status != Unknown {
		t.Fatalf("child down: %+v", comps)
	}
}

func TestMergeTenantWorstInstallWins(t *testing.T) {
	a := Source{Label: "vc1/openstack", Components: []Component{{"identity", OK, "http 200"}, {"image", OK, "http 300"}}}
	b := Source{Label: "vc2/openstack", Components: []Component{{"identity", Critical, "URLError"}, {"network", Warning, "http 404"}}}
	got := MergeTenant([]Source{b, a})
	want := []Component{{"identity", Critical, "vc2/openstack: URLError"}, {"image", OK, "vc1/openstack: http 300"},
		{"network", Warning, "vc2/openstack: http 404"}, {ServiceComponent, Critical, WorstReason}}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("got %+v\nwant %+v", got, want)
	}
	// One install: the emitter's reasons, unprefixed.
	if got := MergeTenant([]Source{a}); got[0].Reason != "http 200" || got[2].Status != OK {
		t.Fatalf("single: %+v", got)
	}
}

func TestParseExpected(t *testing.T) {
	es, err := ParseExpected(" identity=keystone-api, volumev3|block-storage=cinder-api ,network,")
	if err != nil || len(es) != 3 || es[1].Name() != "volumev3" || es[1].Types[1] != "block-storage" || es[1].Marker != "cinder-api" || es[2].Marker != "" {
		t.Fatalf("%+v %v", es, err)
	}
	for _, bad := range []string{"=x", "_service=x", "a=x,a=y", "a||b=x"} {
		if _, err := ParseExpected(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// ---- the real Prober against real HTTP behaviours ----

type probeRig struct {
	srv  *httptest.Server
	addr string
	p    *Prober
}

// newProbeRig serves the endpoints; advertised URLs name child Services
// (<svc>.openstack[:port]) and the Mapper sends them to the test server, refusing anything else.
func newProbeRig(t *testing.T, timeout time.Duration) *probeRig {
	t.Helper()
	release := make(chan struct{})
	var once sync.Once
	mux := http.NewServeMux()
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/glance", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(300)
		_, _ = w.Write([]byte(`{"versions":{}}`))
	})
	mux.HandleFunc("/v2.1", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/v2.1/", http.StatusFound) })
	mux.HandleFunc("/v2.1/", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("/to503", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/503", http.StatusFound) })
	mux.HandleFunc("/away", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "http://evil.example/", http.StatusFound)
	})
	mux.HandleFunc("/loop", func(w http.ResponseWriter, r *http.Request) { http.Redirect(w, r, "/loop", http.StatusFound) })
	mux.HandleFunc("/503", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) })
	mux.HandleFunc("/404", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) })
	mux.HandleFunc("/v3/", func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.RawPath+r.URL.Path, "(tenant_id)s") {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(401)
	})
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("/slowbody", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Length", "10")
		w.WriteHeader(200)
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	mux.HandleFunc("/hangup", func(w http.ResponseWriter, r *http.Request) {
		c, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			c.Close()
		}
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(func() { once.Do(func() { close(release) }); srv.Close() })
	addr := srv.Listener.Addr().String()
	return &probeRig{srv: srv, addr: addr, p: &Prober{Timeout: timeout, Map: func(raw string) (string, error) {
		u, err := url.Parse(raw)
		if err != nil {
			return "", fmt.Errorf("unparseable URL")
		}
		if !strings.HasSuffix(u.Hostname(), ".openstack") {
			return "", fmt.Errorf("host %s is not a child cluster Service name", u.Hostname())
		}
		if strings.HasPrefix(u.Hostname(), "down.") {
			u.Host = "127.0.0.1:1" // nothing listens: connection refused
		} else {
			u.Host = addr
		}
		return u.String(), nil
	}}}
}

func TestProberMatchesTheEmittersCriteria(t *testing.T) {
	r := newProbeRig(t, 300*time.Millisecond)
	for _, c := range []struct{ url, status, reason string }{
		{"http://keystone-api.openstack:5000/", OK, "http 200"},
		{"http://glance-api.openstack:9292/glance", OK, "http 300"},               // Glance's version list
		{"http://nova-api.openstack:8774/v2.1", OK, "http 200"},                   // 302 followed, like urllib
		{"http://nova-api.openstack:8774/to503", Critical, "http 503"},            // the target's answer counts
		{"http://cinder-api.openstack:8776/v3/%(tenant_id)s", OK, "http 401"},     // unsubstituted template sent
		{"http://neutron-server.openstack:9696/404", Warning, "http 404"},         //
		{"http://neutron-server.openstack:9696/503", Critical, "http 503"},        //
		{"http://heat-api.openstack:8004/slow", Unknown, "timeout"},               // no answer in time
		{"http://heat-api.openstack:8004/slowbody", Unknown, "timeout"},           // answer stalls
		{"http://heat-api.openstack:8004/hangup", Critical, "RemoteDisconnected"}, // closed without answering
		{"http://down.openstack:1/", Critical, "URLError"},                        // connection refused
		{"http://nova-api.openstack:8774/loop", OK, "http 302"},                   // urllib gives up, raises the 302
		{"http://public.example.com/", Unknown, "not probed: host public.example.com is not a child cluster Service name"},
	} {
		st, why := r.p.Probe(context.Background(), c.url)
		if st != c.status || why != c.reason {
			t.Errorf("%s: %s %q, want %s %q", c.url, st, why, c.status, c.reason)
		}
	}
	st, why := r.p.Probe(context.Background(), "http://nova-api.openstack:8774/away")
	if st != Unknown || !strings.HasPrefix(why, "not probed: redirect refused") {
		t.Errorf("redirect off the child: %s %q", st, why)
	}
}

func TestProberSendsNoCredential(t *testing.T) {
	var got http.Header
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = r.Header.Clone() }))
	defer srv.Close()
	p := &Prober{Map: func(string) (string, error) { return srv.URL, nil }, Timeout: time.Second}
	if st, _ := p.Probe(context.Background(), "http://x.openstack/"); st != OK {
		t.Fatal(st)
	}
	if got.Get("X-Auth-Token") != "" || got.Get("Authorization") != "" {
		t.Fatalf("probe carried a credential: %v", got)
	}
}

func TestDialErrorsAreURLError(t *testing.T) {
	p := &Prober{Map: func(string) (string, error) { return "http://svc.openstack:1/", nil }, Timeout: 100 * time.Millisecond,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			<-ctx.Done() // a connect that never completes: urllib wraps the connect timeout in URLError
			return nil, ctx.Err()
		}}
	if st, why := p.Probe(context.Background(), "http://svc.openstack:1/"); st != Critical || why != ErrURL {
		t.Fatalf("connect timeout: %s %s", st, why)
	}
}
