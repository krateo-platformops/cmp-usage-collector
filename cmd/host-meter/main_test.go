package main

import (
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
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
	srv := httptest.NewServer(metricsMux(reg))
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
