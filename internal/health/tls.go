package health

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
)

// TLSOptions is the optional trust of the ClickHouse connection. The zero value changes nothing: the client keeps
// the transport it had, and an https:// URL is verified against the system roots as before.
//
// CAFile adds a CA to the system roots (they stay trusted). ServerName is the name the server certificate must carry
// when it is not the host of the URL. The server certificate is always verified, the lowest protocol version is TLS
// 1.2, and no setting skips the check.
//
// CAFile is read again before every request, so a changed CA takes effect without a restart. Each distinct CA has its
// own http.Transport (and so its own connection pool): when the file changes, a new transport with the new trust takes
// over and the old one is told to close its idle connections. The old transport never gets another request, so a
// connection that was busy at that moment is closed when its request ends, and the next request opens a new one under the
// new CA. If the file is unreadable or holds no certificate at that later moment, the last good CA stays in use (never
// "no check") and the problem is logged once per distinct problem. Mount the file from a directory, not with a
// single-file mount, or a changed file never shows up.
type TLSOptions struct {
	URL        string // the ClickHouse URL, to tell whether the settings can apply (https)
	CAFile     string
	ServerName string
	Log        logr.Logger
}

// NewTransport returns the transport for the ClickHouse client, or nil when no TLS setting is given (the caller
// then keeps http.DefaultTransport, so nothing changes). It refuses a CA file or server name with a URL that is
// not https (they would be ignored and the traffic would stay plain), and a CA file that is missing, unreadable or
// holds no certificate. The returned transport is private to the ClickHouse client; http.DefaultTransport is not touched.
func NewTransport(o TLSOptions) (http.RoundTripper, error) {
	if o.CAFile == "" && o.ServerName == "" {
		return nil, nil
	}
	u, err := url.Parse(o.URL)
	if err != nil || !strings.EqualFold(u.Scheme, "https") {
		return nil, errors.New("TLS: a CA file or a server name is set but the ClickHouse URL is not https://; use an https URL or clear them")
	}
	var src *caSource
	if o.CAFile != "" {
		src = &caSource{path: o.CAFile, log: o.Log}
		b, pool, err := src.load()
		if err != nil {
			return nil, err
		}
		src.pem, src.pool = b, pool
	}
	sys := systemPool()
	// build makes the transport for one trust (a CA generation). The private transport does its own TLS in
	// DialTLSContext. A proxy would carry the TLS itself with the transport's default trust, so this client does not use
	// one (HTTP_PROXY and HTTPS_PROXY are ignored): ClickHouse is an in-cluster service.
	build := func(pool *x509.CertPool) *http.Transport {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		tr.Proxy = nil
		tr.ForceAttemptHTTP2 = false
		tr.DialTLSContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			d := tls.Dialer{
				NetDialer: &net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second},
				// ServerName empty: the dialer uses the host of addr.
				Config: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12, ServerName: o.ServerName},
			}
			return d.DialContext(ctx, network, addr)
		}
		return tr
	}
	r := &refreshing{src: src, build: build}
	if src != nil {
		_, r.gen = src.current()
		r.cur = build(src.poolNow())
	} else {
		r.cur = build(sys)
	}
	return r, nil
}

// refreshing holds the transport of the current CA generation.
type refreshing struct {
	src   *caSource
	build func(*x509.CertPool) *http.Transport

	mu  sync.Mutex
	cur *http.Transport
	gen uint64
}

func (r *refreshing) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	if r.src != nil {
		if pool, gen := r.src.current(); gen != r.gen {
			old := r.cur
			r.cur, r.gen = r.build(pool), gen
			// The old transport gets no further request: its idle connections close now and the busy ones when
			// their request ends (a transport's close-idle flag is only reset by a later request).
			old.CloseIdleConnections()
		}
	}
	t := r.cur
	r.mu.Unlock()
	return t.RoundTrip(req)
}

func (r *refreshing) CloseIdleConnections() {
	r.mu.Lock()
	t := r.cur
	r.mu.Unlock()
	t.CloseIdleConnections()
}

func systemPool() *x509.CertPool {
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		return x509.NewCertPool()
	}
	return pool
}

// caSource holds the trust: the system roots plus the CA file, read again on demand.
type caSource struct {
	path string
	log  logr.Logger

	mu      sync.Mutex
	pem     []byte // content of the last good file
	pool    *x509.CertPool
	gen     uint64 // counts the good files seen after the first
	lastBad string // the problem already logged, so the same problem is logged once
}

func (c *caSource) load() ([]byte, *x509.CertPool, error) {
	b, err := os.ReadFile(c.path)
	if err != nil {
		return nil, nil, fmt.Errorf("TLS: the CA file %q cannot be read: %w", c.path, err)
	}
	pool := systemPool()
	if !pool.AppendCertsFromPEM(b) {
		return nil, nil, fmt.Errorf("TLS: the CA file %q holds no certificate", c.path)
	}
	return b, pool, nil
}

// poolNow returns the pool in use without reading the file.
func (c *caSource) poolNow() *x509.CertPool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pool
}

// current returns the pool for a new connection. A changed good file replaces the pool; a bad file keeps the last good one.
func (c *caSource) current() (*x509.CertPool, uint64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, pool, err := c.load()
	if err != nil {
		if msg := err.Error(); msg != c.lastBad {
			c.lastBad = msg
			c.log.Error(err, "TLS: the CA file is unusable; the last good CA stays in use")
		}
		return c.pool, c.gen
	}
	if c.lastBad != "" {
		c.lastBad = ""
		c.log.Info("TLS: the CA file is usable again", "file", c.path)
	}
	if !bytes.Equal(b, c.pem) {
		c.pem, c.pool = b, pool
		c.gen++
		c.log.Info("TLS: the CA file changed; new connections use it", "file", c.path)
	}
	return c.pool, c.gen
}
