package childreader

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func metaTime(t time.Time) metav1.Time { return metav1.NewTime(t) }

func metaTimePtr(t time.Time) *metav1.Time { m := metav1.NewTime(t); return &m }

// Metrics are the reader's own counters: every failure that writes nothing is counted here.
type Metrics struct {
	polls       *prometheus.CounterVec
	children    prometheus.Gauge
	defs        prometheus.Gauge
	defsInvalid prometheus.Gauge
	refreshF    *prometheus.CounterVec
	postF       *prometheus.CounterVec
	windows     prometheus.Counter
	records     prometheus.Counter
	gapsC       prometheus.Counter
	revs        prometheus.Counter
	extractF    prometheus.Counter
	metricsFB   prometheus.Counter
	samplesW    prometheus.Counter
	samplesSkip *prometheus.CounterVec
	tagsDropped *prometheus.CounterVec
}

// NewMetrics registers the counters on reg (nil registers nothing).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		polls:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_polls_total", Help: "Child snapshots by result: ok, or the failure class (unreachable, unauthorized, forbidden_kind, no_credential)."}, []string{"result"}),
		children:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_children", Help: "Compositions that stand for a tenant child."}),
		defs:        prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_meter_definitions", Help: "Valid MeterDefinitions in use."}),
		defsInvalid: prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_meter_definitions_invalid", Help: "MeterDefinitions skipped because they do not parse."}),
		refreshF:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_refresh_failures_total", Help: "Failed reads of the parent (children, meterdefinitions, records)."}, []string{"what"}),
		postF:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_post_failures_total", Help: "Failed calls to showback."}, []string{"kind"}),
		windows:     prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_windows_written_total", Help: "Compute windows posted."}),
		records:     prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_records_posted_total", Help: "Compute usage records posted."}),
		gapsC:       prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_window_gaps_total", Help: "Compute windows never written (child unreadable past the retry limit). Never zero-filled."}),
		revs:        prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_revisions_posted_total", Help: "Ledger revisions posted."}),
		extractF:    prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_extract_failures_total", Help: "Objects a MeterDefinition matched but whose quantity could not be read."}),
		metricsFB:   prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_pod_metrics_fallback_total", Help: "Snapshots that fell back to requests because pod metrics could not be read."}),
		samplesW:    prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_samples_posted_total", Help: "One-minute utilization sample rows posted (a monitoring series, never rated)."}),
		samplesSkip: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_samples_skipped_total", Help: "One-minute samples not written, by reason: partial (the minute was covered by two holders of the lease, or part of it unsampled), dropped (showback unreachable past the late limit), refused (showback refused them). Never zero-filled."}, []string{"reason"}),
		tagsDropped: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_tag_values_dropped_total", Help: "Values of a configured tag label left out of the usage rows because they are not a valid tag value, by reason: too_long, invalid (not UTF-8, or a control character). Counted once per composition per poll; the row is posted without that tag."}, []string{"reason"}),
	}
	if reg != nil {
		reg.MustRegister(m.tagsDropped, m.samplesW, m.samplesSkip, m.polls, m.children, m.defs, m.defsInvalid, m.refreshF, m.postF, m.windows, m.records, m.gapsC, m.revs, m.extractF, m.metricsFB)
	}
	return m
}

func (m *Metrics) poll(result string) { m.polls.WithLabelValues(result).Inc() }
func (m *Metrics) setChildren(n int)  { m.children.Set(float64(n)) }
func (m *Metrics) setDefs(n, invalid int) {
	m.defs.Set(float64(n))
	m.defsInvalid.Set(float64(invalid))
}
func (m *Metrics) refreshFail(what string) { m.refreshF.WithLabelValues(what).Inc() }
func (m *Metrics) postFail(kind string)    { m.postF.WithLabelValues(kind).Inc() }
func (m *Metrics) windowWritten(recs int)  { m.windows.Inc(); m.records.Add(float64(recs)) }
func (m *Metrics) gaps(n int)              { m.gapsC.Add(float64(n)) }
func (m *Metrics) revisions(n int)         { m.revs.Add(float64(n)) }
func (m *Metrics) extractFailed(n int)     { m.extractF.Add(float64(n)) }
func (m *Metrics) metricsFallback()        { m.metricsFB.Inc() }

func (m *Metrics) tagDropped(reason string, n int) {
	m.tagsDropped.WithLabelValues(reason).Add(float64(n))
}
