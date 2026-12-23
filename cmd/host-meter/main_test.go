package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/krateo-platformops/cmp-usage-collector/internal/capwait"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func TestValidateRefusesBadConfiguration(t *testing.T) {
	ok := func() error { return validate("http://showback", false, 5*time.Minute, time.Minute, 4) }
	if err := ok(); err != nil {
		t.Fatal(err)
	}
	for name, err := range map[string]error{
		"no url":      validate("", false, 5*time.Minute, time.Minute, 4),
		"short":       validate("http://x", false, 30*time.Second, time.Minute, 4),
		"fraction":    validate("http://x", false, 90*time.Second+time.Millisecond, time.Minute, 4),
		"poll":        validate("http://x", false, 5*time.Minute, 0, 4),
		"concurrency": validate("http://x", false, 5*time.Minute, time.Minute, 0),
	} {
		if err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := validate("", true, 5*time.Minute, time.Minute, 4); err != nil {
		t.Errorf("dry-run needs no showback: %v", err)
	}
}

func TestParseMetricsRefusesUnknownAndAcceptsTheSandboxSet(t *testing.T) {
	set, err := parseMetrics(strings.Join(sandboxMetrics, ","))
	if err != nil || len(set) != 3 {
		t.Fatalf("%v %v", set, err)
	}
	for _, bad := range []string{"blueprint.active", "bogus"} {
		if _, err := parseMetrics(bad); err == nil {
			t.Errorf("%s accepted", bad)
		}
	}
}

// The counter of a holder without a Lease epoch is on the registry the process serves: exported as 0 at the first scrape, 1 after one acquisition
// without a tenure (the Elector's NoTenure hook is this counter's Inc).
func TestTenureCounterIsServedOnTheMetricsEndpoint(t *testing.T) {
	reg, noTenure := newRegistry()
	srv := httptest.NewServer(metricsMux(reg, new(atomic.Bool)))
	defer srv.Close()
	scrape := func() string {
		resp, err := srv.Client().Get(srv.URL + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return string(b)
	}
	if got := scrape(); !strings.Contains(got, "\ncmp_usage_collector_lease_tenure_unestablished_total 0\n") {
		t.Errorf("not exported as 0 at start:\n%s", got)
	}
	noTenure.Inc()
	if got := scrape(); !strings.Contains(got, "\ncmp_usage_collector_lease_tenure_unestablished_total 1\n") {
		t.Errorf("not 1 after an increment:\n%s", got)
	}
}

// capsShowback announces usagePieces and usagePieceEpoch always and usageSamples only from the Nth question on; every other request is
// a post, which must never happen while the process waits.
type capsShowback struct {
	srv   *httptest.Server
	asks  atomic.Int32
	posts atomic.Int32
}

func newCapsShowback(t *testing.T, samplesAfter int32) *capsShowback {
	f := &capsShowback{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/capabilities" {
			f.posts.Add(1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		samples := f.asks.Add(1) > samplesAfter
		_, _ = io.WriteString(w, fmt.Sprintf(`{"usagePieces":true,"usagePieceEpoch":true,"usageSamples":%t}`, samples))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func gaugeOf(t *testing.T, reg *prometheus.Registry, capability string) float64 {
	t.Helper()
	mfs, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, mf := range mfs {
		if mf.GetName() != "cmp_usage_collector_waiting_for_showback_capability" {
			continue
		}
		for _, m := range mf.GetMetric() {
			if m.GetLabel()[0].GetValue() == capability {
				return m.GetGauge().GetValue()
			}
		}
	}
	t.Fatalf("no waiting gauge for %s", capability)
	return 0
}

func readyz(t *testing.T, mux http.Handler) int {
	t.Helper()
	rec := httptest.NewRecorder()
	mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	return rec.Code
}

// The child reader that is configured for samples, against a showback that does not announce usageSamples yet, stays up and not ready
// (liveness keeps answering), posts nothing, and is ready as soon as showback announces it: it used to exit and crash-loop.
func TestChildReaderWaitsForSamplesCapabilityNotReadyThenReady(t *testing.T) {
	f := newCapsShowback(t, 6)
	reg, _ := newRegistry()
	var ready atomic.Bool
	gauge := capwait.NewGauge(reg, "usagePieces", "usagePieceEpoch", "usageSamples")
	mux := metricsMux(reg, &ready)
	sink := &showback.Client{BaseURL: f.srv.URL, HTTP: f.srv.Client()}

	var sawNotReady, sawWaitingGauge, liveWhileWaiting bool
	pause := func(ctx context.Context, _ time.Duration) error {
		sawNotReady = sawNotReady || readyz(t, mux) == http.StatusServiceUnavailable
		sawWaitingGauge = sawWaitingGauge || gaugeOf(t, reg, "usageSamples") == 1
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
		liveWhileWaiting = liveWhileWaiting || rec.Code == http.StatusOK
		return ctx.Err()
	}
	err := awaitShowback(context.Background(), requiredCapabilities(sink, true, true, false), logr.Discard(), &ready, gauge, 30*time.Second, capwait.Waiter{Sleep: pause})
	if err != nil {
		t.Fatal(err)
	}
	if !sawNotReady || !sawWaitingGauge || !liveWhileWaiting {
		t.Fatalf("while waiting: not ready %v, gauge 1 %v, live %v", sawNotReady, sawWaitingGauge, liveWhileWaiting)
	}
	if readyz(t, mux) != http.StatusOK || gaugeOf(t, reg, "usageSamples") != 0 {
		t.Fatal("not ready, or the gauge still 1, after showback announced usageSamples")
	}
	if f.posts.Load() != 0 {
		t.Fatalf("%d posts while waiting", f.posts.Load())
	}
}

func TestAwaitShowbackStopsCleanlyWhenAskedToWhileWaiting(t *testing.T) {
	f := newCapsShowback(t, 1<<30)
	reg, _ := newRegistry()
	var ready atomic.Bool
	ctx, cancel := context.WithCancel(context.Background())
	n := 0
	pause := func(ctx context.Context, _ time.Duration) error {
		if n++; n == 3 {
			cancel()
		}
		return ctx.Err()
	}
	sink := &showback.Client{BaseURL: f.srv.URL, HTTP: f.srv.Client()}
	err := awaitShowback(ctx, requiredCapabilities(sink, false, true, false), logr.Discard(), &ready, capwait.NewGauge(reg, "usageSamples"), 30*time.Second, capwait.Waiter{Sleep: pause})
	if !errors.Is(err, context.Canceled) || ready.Load() || f.posts.Load() != 0 {
		t.Fatalf("err %v, ready %v, posts %d", err, ready.Load(), f.posts.Load())
	}
}

// A showback that refuses the question (here: the token is wrong) is a configuration problem: bounded, loud, never an endless wait shown as
// "waiting for a capability".
func TestAwaitShowbackDoesNotWaitForeverOnARefusal(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	defer srv.Close()
	reg, _ := newRegistry()
	var ready atomic.Bool
	clock := time.Unix(0, 0)
	w := capwait.Waiter{Now: func() time.Time { return clock }, Sleep: func(_ context.Context, d time.Duration) error { clock = clock.Add(d); return nil }}
	sink := &showback.Client{BaseURL: srv.URL, HTTP: srv.Client()}
	if err := awaitShowback(context.Background(), requiredCapabilities(sink, false, true, false), logr.Discard(), &ready, capwait.NewGauge(reg, "usageSamples"), 30*time.Second, w); err != nil {
		t.Fatal(err)
	}
	if got := clock.Sub(time.Unix(0, 0)); got > 3*time.Minute {
		t.Fatalf("retried for %s", got)
	}
	if gaugeOf(t, reg, "usageSamples") != 0 {
		t.Fatal("a refusal is not 'waiting for the capability'")
	}
}

func TestRequiredCapabilitiesFollowTheConfiguration(t *testing.T) {
	c := &showback.Client{}
	names := func(l bool, s bool, rt ...bool) string {
		var n []string
		for _, c := range requiredCapabilities(c, l, s, len(rt) > 0 && rt[0]) {
			n = append(n, c.name)
		}
		return strings.Join(n, ",")
	}
	for got, want := range map[string]string{
		names(false, false):      "usagePieces",
		names(true, false):       "usagePieces,usagePieceEpoch",
		names(true, true):        "usagePieces,usagePieceEpoch,usageSamples",
		names(false, true):       "usagePieces,usageSamples",
		names(true, false, true): "usagePieces,usagePieceEpoch,resourceTags",
	} {
		if got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}
