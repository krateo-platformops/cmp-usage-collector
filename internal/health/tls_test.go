package health

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
)

type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pem  []byte
}

func newTestCA(t *testing.T, cn string) testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: cn},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return testCA{cert: cert, key: key, pem: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})}
}

func (ca testCA) leaf(t *testing.T, dns []string, ips []net.IP) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()), Subject: pkix.Name{CommonName: "server"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		DNSNames: dns, IPAddresses: ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// httpsServer is a real TLS listener answering 200 "ok" to every request. It returns its https URL.
func httpsServer(t *testing.T, cert tls.Certificate) string {
	t.Helper()
	return httpsServerH(t, cert, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "ok") }))
}

func httpsServerH(t *testing.T, cert tls.Certificate, h http.Handler) string {
	t.Helper()
	s := httptest.NewUnstartedServer(h)
	s.TLS = &tls.Config{Certificates: []tls.Certificate{cert}}
	s.StartTLS()
	t.Cleanup(s.Close)
	return s.URL
}

func writeFile(t *testing.T, dir, name string, b []byte) string {
	t.Helper()
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, b, 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

type lines struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lines) logger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.b.WriteString(prefix + args + "\n")
	}, funcr.Options{})
}
func (l *lines) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return strings.Count(l.b.String(), sub)
}
func (l *lines) String() string { l.mu.Lock(); defer l.mu.Unlock(); return l.b.String() }

func get(rt http.RoundTripper, url string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	resp, err := rt.RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body) // read it all so the keep-alive connection is reused
	if resp.StatusCode != 200 {
		return fmt.Errorf("status %d", resp.StatusCode)
	}
	return nil
}

func isCertErr(err error) bool {
	var u x509.UnknownAuthorityError
	var h x509.HostnameError
	var v *tls.CertificateVerificationError
	return errors.As(err, &u) || errors.As(err, &h) || errors.As(err, &v)
}

var loopback = []net.IP{net.ParseIP("127.0.0.1")}

func TestTransportRightCA(t *testing.T) {
	ca := newTestCA(t, "ca")
	url := httpsServer(t, ca.leaf(t, nil, loopback))
	f := writeFile(t, t.TempDir(), "ca.crt", ca.pem)
	rt, err := NewTransport(TLSOptions{URL: url, CAFile: f})
	if err != nil || rt == nil {
		t.Fatalf("NewTransport: %v %v", rt, err)
	}
	if err := get(rt, url); err != nil {
		t.Fatalf("right CA: %v", err)
	}
}

func TestTransportWrongCA(t *testing.T) {
	ca, other := newTestCA(t, "ca"), newTestCA(t, "other")
	url := httpsServer(t, ca.leaf(t, nil, loopback))
	dir := t.TempDir()
	good := writeFile(t, dir, "good.crt", ca.pem)
	wrong := writeFile(t, dir, "wrong.crt", other.pem)
	rt, err := NewTransport(TLSOptions{URL: url, CAFile: good})
	if err != nil {
		t.Fatal(err)
	}
	if err := get(rt, url); err != nil {
		t.Fatalf("positive control (right CA): %v", err)
	}
	rt, err = NewTransport(TLSOptions{URL: url, CAFile: wrong})
	if err != nil {
		t.Fatal(err)
	}
	if err := get(rt, url); err == nil || !isCertErr(err) {
		t.Fatalf("a server of another CA must be refused with a certificate error, got %v", err)
	}
}

func TestTransportWrongName(t *testing.T) {
	ca := newTestCA(t, "ca")
	// The certificate has a DNS name only; the URL host is an IP that is not in it.
	url := httpsServer(t, ca.leaf(t, []string{"clickhouse.test"}, nil))
	f := writeFile(t, t.TempDir(), "ca.crt", ca.pem)
	rt, err := NewTransport(TLSOptions{URL: url, CAFile: f})
	if err != nil {
		t.Fatal(err)
	}
	var h x509.HostnameError
	if err := get(rt, url); !errors.As(err, &h) {
		t.Fatalf("the URL host is not in the certificate: want a hostname error, got %v", err)
	}
	// Positive control: the right ServerName passes; another name is refused.
	ok, _ := NewTransport(TLSOptions{URL: url, CAFile: f, ServerName: "clickhouse.test"})
	if err := get(ok, url); err != nil {
		t.Fatalf("ServerName in the certificate: %v", err)
	}
	bad, _ := NewTransport(TLSOptions{URL: url, CAFile: f, ServerName: "other.test"})
	if err := get(bad, url); !errors.As(err, &h) {
		t.Fatalf("ServerName not in the certificate: want a hostname error, got %v", err)
	}
}

func TestTransportNoCAMeansSystemRootsOnly(t *testing.T) {
	ca := newTestCA(t, "ca")
	url := httpsServer(t, ca.leaf(t, nil, loopback))
	// A server name alone gives a private transport that trusts the system roots only.
	rt, err := NewTransport(TLSOptions{URL: url, ServerName: "127.0.0.1"})
	if err != nil {
		t.Fatal(err)
	}
	if err := get(rt, url); err == nil || !isCertErr(err) {
		t.Fatalf("a private CA that is not given must be refused, got %v", err)
	}
}

func TestTransportRefusesOldProtocol(t *testing.T) {
	ca := newTestCA(t, "ca")
	s := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { fmt.Fprint(w, "ok") }))
	s.TLS = &tls.Config{Certificates: []tls.Certificate{ca.leaf(t, nil, loopback)}, MinVersion: tls.VersionTLS10, MaxVersion: tls.VersionTLS11}
	s.StartTLS()
	t.Cleanup(s.Close)
	f := writeFile(t, t.TempDir(), "ca.crt", ca.pem)
	rt, _ := NewTransport(TLSOptions{URL: s.URL, CAFile: f})
	if err := get(rt, s.URL); err == nil {
		t.Fatal("a server that offers TLS 1.1 at most must be refused")
	}
}

// A changed CA takes effect without a restart. Every refusal has its positive control. The first request leaves an idle
// keep-alive connection to the old server, which must not outlive the change.
func TestTransportChangedCA(t *testing.T) {
	oldCA, newCA := newTestCA(t, "old"), newTestCA(t, "new")
	oldURL := httpsServer(t, oldCA.leaf(t, nil, loopback))
	newURL := httpsServer(t, newCA.leaf(t, nil, loopback))
	dir := t.TempDir()
	f := writeFile(t, dir, "ca.crt", oldCA.pem)
	rt, err := NewTransport(TLSOptions{URL: oldURL, CAFile: f})
	if err != nil {
		t.Fatal(err)
	}
	if err := get(rt, oldURL); err != nil {
		t.Fatalf("old CA, server of the old CA (positive control): %v", err)
	}
	if err := get(rt, newURL); err == nil || !isCertErr(err) {
		t.Fatalf("old CA, server of the new CA must be refused, got %v", err)
	}
	writeFile(t, dir, "ca.crt", newCA.pem) // replaced while the program runs
	if err := get(rt, newURL); err != nil {
		t.Fatalf("new CA, server of the new CA: %v", err)
	}
	if err := get(rt, oldURL); err == nil || !isCertErr(err) {
		t.Fatalf("new CA replaced the old: a server of the old CA must be refused now, even over a connection that was open, got %v", err)
	}
}

// A file that goes bad later keeps the last good CA, never no check; each distinct problem is logged once.
func TestTransportBrokenFileKeepsLastGood(t *testing.T) {
	ca, other := newTestCA(t, "ca"), newTestCA(t, "other")
	url := httpsServer(t, ca.leaf(t, nil, loopback))
	otherURL := httpsServer(t, other.leaf(t, nil, loopback))
	dir := t.TempDir()
	f := writeFile(t, dir, "ca.crt", ca.pem)
	lg := &lines{}
	rt, err := NewTransport(TLSOptions{URL: url, CAFile: f, Log: lg.logger()})
	if err != nil {
		t.Fatal(err)
	}
	if err := get(rt, url); err != nil {
		t.Fatalf("positive control: %v", err)
	}
	check := func(why string) {
		t.Helper()
		if err := get(rt, url); err != nil {
			t.Fatalf("%s: the last good CA must stay in use, got %v", why, err)
		}
		if err := get(rt, otherURL); err == nil || !isCertErr(err) {
			t.Fatalf("%s: a server outside the last good CA must still be refused (never no check), got %v", why, err)
		}
	}
	writeFile(t, dir, "ca.crt", []byte("not a certificate\n"))
	check("garbage")
	check("garbage again")
	if n := lg.count("holds no certificate"); n != 1 {
		t.Errorf("the same problem must be logged once, logged %d times:\n%s", n, lg.String())
	}
	if err := os.Remove(f); err != nil {
		t.Fatal(err)
	}
	check("file removed")
	check("file removed again")
	if n := lg.count("cannot be read"); n != 1 {
		t.Errorf("a missing file must be logged once, logged %d times:\n%s", n, lg.String())
	}
	writeFile(t, dir, "ca.crt", other.pem)
	if err := get(rt, otherURL); err != nil {
		t.Fatalf("a good file again: %v", err)
	}
	if err := get(rt, url); err == nil || !isCertErr(err) {
		t.Fatalf("the replaced CA no longer counts, got %v", err)
	}
}

func TestNewTransportSettings(t *testing.T) {
	dir := t.TempDir()
	ca := newTestCA(t, "ca")
	good := writeFile(t, dir, "ca.crt", ca.pem)
	empty := writeFile(t, dir, "empty.crt", nil)
	junk := writeFile(t, dir, "junk.crt", []byte("not a certificate\n"))
	const https, http1 = "https://ch.test:8443", "http://ch.test:8123"
	cases := []struct {
		name string
		o    TLSOptions
		want string // substring of the error, "" = none
		nilT bool   // the transport is nil: nothing changes
	}{
		{"nothing set, http", TLSOptions{URL: http1}, "", true},
		{"nothing set, https (system roots as before)", TLSOptions{URL: https}, "", true},
		{"good CA, https", TLSOptions{URL: https, CAFile: good}, "", false},
		{"CA file missing", TLSOptions{URL: https, CAFile: filepath.Join(dir, "nope.crt")}, "cannot be read", false},
		{"CA file empty", TLSOptions{URL: https, CAFile: empty}, "holds no certificate", false},
		{"CA file without a certificate", TLSOptions{URL: https, CAFile: junk}, "holds no certificate", false},
		{"CA file with an http URL", TLSOptions{URL: http1, CAFile: good}, "not https", false},
		{"server name with an http URL", TLSOptions{URL: http1, ServerName: "x"}, "not https", false},
	}
	for _, c := range cases {
		rt, err := NewTransport(c.o)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: unexpected error %v", c.name, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s: want an error containing %q, got %v", c.name, c.want, err)
		case c.want == "" && c.nilT != (rt == nil):
			t.Errorf("%s: transport nil = %v, want %v", c.name, rt == nil, c.nilT)
		}
	}
}

// A connection that is BUSY when the CA changes must not outlive the change: when its request ends, the next request
// opens a new connection under the new CA, and a server of the old CA is refused.
func TestTransportBusyConnectionDoesNotOutliveChange(t *testing.T) {
	oldCA, newCA := newTestCA(t, "old"), newTestCA(t, "new")
	hold, entered := make(chan struct{}), make(chan struct{}, 1)
	oldURL := httpsServerH(t, oldCA.leaf(t, nil, loopback), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			entered <- struct{}{}
			<-hold
		}
		fmt.Fprint(w, "ok")
	}))
	newURL := httpsServer(t, newCA.leaf(t, nil, loopback))
	dir := t.TempDir()
	f := writeFile(t, dir, "ca.crt", oldCA.pem)
	rt, err := NewTransport(TLSOptions{URL: oldURL, CAFile: f})
	if err != nil {
		t.Fatal(err)
	}
	if err := get(rt, oldURL); err != nil {
		t.Fatalf("positive control, old CA, old server: %v", err)
	}
	res := make(chan error, 1)
	go func() { res <- get(rt, oldURL+"/hold") }() // busy under the old CA
	<-entered
	writeFile(t, dir, "ca.crt", newCA.pem)
	if err := get(rt, newURL); err != nil { // the change is noticed here
		t.Fatalf("new CA, new server: %v", err)
	}
	close(hold)
	if err := <-res; err != nil {
		t.Fatalf("the request that was in flight must finish: %v", err)
	}
	if err := get(rt, oldURL); err == nil || !isCertErr(err) {
		t.Fatalf("the connection that was busy at the change went back to the pool under the old CA: want a certificate error, got %v", err)
	}
}

// Parallel requests while the file flips: no data race (run with -race), and every error is a certificate error.
func TestTransportParallelWhileCAChanges(t *testing.T) {
	a, b := newTestCA(t, "a"), newTestCA(t, "b")
	urlA, urlB := httpsServer(t, a.leaf(t, nil, loopback)), httpsServer(t, b.leaf(t, nil, loopback))
	dir := t.TempDir()
	f := writeFile(t, dir, "ca.crt", a.pem)
	rt, err := NewTransport(TLSOptions{URL: urlA, CAFile: f})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 400)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				u := urlA
				if (i+j)%2 == 1 {
					u = urlB
				}
				if err := get(rt, u); err != nil && !isCertErr(err) {
					errs <- err
				}
			}
		}(i)
	}
	for k := 0; k < 10; k++ {
		if k%2 == 0 {
			writeFile(t, dir, "ca.crt", b.pem)
		} else {
			writeFile(t, dir, "ca.crt", a.pem)
		}
		time.Sleep(5 * time.Millisecond)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("unexpected error: %v", err)
	}
}
