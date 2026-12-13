package hostmeter

import "github.com/prometheus/client_golang/prometheus"

// Metrics are the meter's own counters. Every failure that writes nothing is counted here, so
// a missing window is visible instead of silently absent.
type Metrics struct {
	windows    prometheus.Counter
	records    prometheus.Counter
	postFail   *prometheus.CounterVec
	sampleFail *prometheus.CounterVec
	gaps       prometheus.Counter
	skippedC   *prometheus.CounterVec
	fallbackC  *prometheus.CounterVec
	sbxRefused *prometheus.CounterVec
	fpRatio    *prometheus.GaugeVec
	fpExceeded *prometheus.CounterVec
	unindexed  *prometheus.GaugeVec
}

// NewMetrics registers the counters on reg (nil registers nothing).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		windows:    prometheus.NewCounter(prometheus.CounterOpts{Name: "host_meter_windows_written_total", Help: "Windows posted (or computed, in dry-run)."}),
		records:    prometheus.NewCounter(prometheus.CounterOpts{Name: "host_meter_records_posted_total", Help: "Usage records posted."}),
		postFail:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_post_failures_total", Help: "Failed posts to showback."}, []string{"kind"}),
		sampleFail: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_sample_failures_total", Help: "Failed reads of the host cluster."}, []string{"what"}),
		gaps:       prometheus.NewCounter(prometheus.CounterOpts{Name: "host_meter_window_gaps_total", Help: "Windows never written (host unreadable past the retry limit). Never zero-filled."}),
		skippedC:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_skipped_containers_total", Help: "Container observations not metered here (adapter-metered blueprints)."}, []string{"reason"}),
		fallbackC:  prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_unattributed_containers_total", Help: "Container observations billed as _unattributed."}, []string{"reason"}),
		sbxRefused: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_sandbox_refused_total", Help: "Sandbox run namespaces whose chart digest is not the blueprint's approved digest (billed as _unattributed), once per namespace and reason."}, []string{"reason"}),
		fpRatio:    prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "host_meter_platform_footprint_ratio", Help: "Per tenant, the last closed window's _platform usage divided by the expected footprint (1 = as expected). Only set when the footprint check is enabled; never read by billing."}, []string{"tenant", "resource"}),
		fpExceeded: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_platform_footprint_exceeded_total", Help: "Tenant windows whose _platform usage exceeded factor x the expected footprint."}, []string{"resource"}),
		unindexed:  prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "host_meter_unattributed_digests", Help: "Per tenant, distinct container image digests seen in the last sample that no index entry holds (billed as _unattributed, reason not_indexed). A tenant running a platform version whose images the index does not know shows here instead of being silently mis-billed."}, []string{"tenant"}),
	}
	if reg != nil {
		reg.MustRegister(m.windows, m.records, m.postFail, m.sampleFail, m.gaps, m.skippedC, m.fallbackC, m.sbxRefused, m.fpRatio, m.fpExceeded, m.unindexed)
	}
	return m
}

func (m *Metrics) skipped(reason string)        { m.skippedC.WithLabelValues(reason).Inc() }
func (m *Metrics) fallback(reason string)       { m.fallbackC.WithLabelValues(reason).Inc() }
func (m *Metrics) sandboxRefused(reason string) { m.sbxRefused.WithLabelValues(reason).Inc() }

// setUnindexed replaces the gauge with the last sample's distinct unindexed digests per tenant;
// a tenant with none drops out of the series.
func (m *Metrics) setUnindexed(byTenant map[string]map[string]struct{}) {
	m.unindexed.Reset()
	for t, set := range byTenant {
		m.unindexed.WithLabelValues(t).Set(float64(len(set)))
	}
}
