package health

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"syscall"
	"time"
)

// Prober is the emitter's probe(url): an unauthenticated GET of an advertised endpoint, with
// a per-operation timeout (5s in the emitter), redirects followed as urllib follows them (301,
// 302, 303, 307 and 308, at most 10).
//
// Unlike the emitter it connects to nothing the installation's Mapper refuses: every URL,
// including every redirect target, is mapped onto a host-side Service of the same child first
// (docs/design.md, "What the collector connects to"). An endpoint the Mapper refuses is
// Unknown ("not probed: ..."), and so is a redirect to a target it refuses (urllib would have
// followed it anywhere).
type Prober struct {
	// Map rewrites an advertised URL into the one to connect to, or refuses it.
	Map func(raw string) (string, error)
	// Timeout bounds connecting, waiting for the answer, and reading it (each).
	Timeout time.Duration
	// DialContext overrides the dialer (tests); nil uses net.Dialer.
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
}

const maxRedirects = 10 // urllib's HTTPRedirectHandler.max_redirections

type dialError struct{ err error }

func (e *dialError) Error() string { return e.err.Error() }
func (e *dialError) Unwrap() error { return e.err }

func (p *Prober) timeout() time.Duration {
	if p.Timeout > 0 {
		return p.Timeout
	}
	return 5 * time.Second
}

// Probe returns the status and reason of one endpoint.
func (p *Prober) Probe(ctx context.Context, raw string) (string, string) {
	cur := escapeTemplates(raw)
	for hops := 0; ; hops++ {
		target, err := p.Map(cur)
		if err != nil {
			return Unknown, "not probed: " + err.Error()
		}
		code, loc, kind := p.get(ctx, cur, target)
		if kind != "" {
			return ClassifyError(kind)
		}
		if !isRedirect(code) || loc == "" || hops >= maxRedirects {
			return Classify(code)
		}
		base, err := url.Parse(cur)
		if err != nil {
			return Classify(code)
		}
		next, err := base.Parse(loc)
		if err != nil {
			return Classify(code)
		}
		switch next.Scheme {
		case "http", "https":
		case "ftp":
			return Unknown, "not probed: redirect to " + next.Scheme + " (not followed)"
		default:
			// urllib refuses to follow it and raises the redirect's own status.
			return Classify(code)
		}
		if _, err := p.Map(next.String()); err != nil {
			// Off this child's Services: never connected to.
			return Unknown, "not probed: redirect refused: " + err.Error()
		}
		cur = next.String()
	}
}

func isRedirect(code int) bool {
	switch code {
	case 301, 302, 303, 307, 308:
		return true
	}
	return false
}

// get performs one GET of target (the mapped URL); advertised is the URL as the catalog names
// it, whose host is the TLS server name. It returns the status code and Location, or the kind
// of transport failure.
func (p *Prober) get(ctx context.Context, advertised, target string) (int, string, string) {
	to := p.timeout()
	dial := p.DialContext
	if dial == nil {
		dial = (&net.Dialer{}).DialContext
	}
	serverName := ""
	if u, err := url.Parse(advertised); err == nil {
		serverName = u.Hostname()
	}
	tr := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dctx, cancel := context.WithTimeout(ctx, to)
			defer cancel()
			c, err := dial(dctx, network, addr)
			if err != nil {
				return nil, &dialError{err}
			}
			return c, nil
		},
		TLSClientConfig:       &tls.Config{ServerName: serverName, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:   to,
		ResponseHeaderTimeout: to,
		DisableKeepAlives:     true,
		Proxy:                 nil,
	}
	defer tr.CloseIdleConnections()
	cl := &http.Client{Transport: tr, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, "", ErrURL
	}
	resp, err := cl.Do(req)
	if err != nil {
		return 0, "", errorKind(err)
	}
	defer resp.Body.Close()
	// The emitter reads the body of a successful answer; a body that stalls is a timeout.
	timer := time.AfterFunc(to, func() { resp.Body.Close() })
	_, rerr := io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	stalled := !timer.Stop()
	if rerr != nil && resp.StatusCode < 300 {
		if stalled {
			return 0, "", ErrTimeout
		}
		return 0, "", errorKind(rerr)
	}
	return resp.StatusCode, resp.Header.Get("Location"), ""
}

// escapeTemplates keeps a catalog URL's unsubstituted Keystone template ("%(tenant_id)s",
// left in by some endpoints) a valid URL: urllib sends it as it is, Go refuses to parse "%(".
func escapeTemplates(u string) string { return strings.ReplaceAll(u, "%(", "%25(") }

// errorKind maps a Go transport error onto the urllib exception the emitter would have seen.
func errorKind(err error) string {
	var de *dialError
	switch {
	case errors.As(err, &de):
		return ErrURL // connect failures: URLError, even a connect timeout
	case isTLS(err):
		return ErrURL
	case errors.Is(err, context.DeadlineExceeded):
		return ErrTimeout
	case errors.Is(err, syscall.ECONNRESET):
		return ErrConnectionReset
	case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
		return ErrRemoteDisconnected
	}
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return ErrTimeout
	}
	return ErrURL
}

func isTLS(err error) bool {
	var rh tls.RecordHeaderError
	var ve *tls.CertificateVerificationError
	if errors.As(err, &rh) || errors.As(err, &ve) {
		return true
	}
	s := err.Error()
	return strings.Contains(s, "tls: ") || strings.Contains(s, "TLS handshake")
}
