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
	reqDefaults *prometheus.GaugeVec
	visible     *prometheus.GaugeVec
	above       *prometheus.GaugeVec
	cut         *prometheus.GaugeVec
	tagKeys     prometheus.Gauge
	tagLedger   prometheus.Gauge
	tagsLeft    *prometheus.CounterVec
}

// NewMetrics registers the counters on reg (nil registers nothing).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		polls:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_polls_total", Help: "Child snapshots by result: ok, incomplete (not taken: the blueprint records were not read yet), or the failure class (unreachable, unauthorized, forbidden_kind, no_credential)."}, []string{"result"}),
		children:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_children", Help: "Compositions that stand for a tenant child."}),
		defs:        prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_meter_definitions", Help: "Valid MeterDefinitions in use."}),
		defsInvalid: prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_meter_definitions_invalid", Help: "MeterDefinitions skipped because they do not parse."}),
		refreshF:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_refresh_failures_total", Help: "Failed or doubtful reads of the parent: platform_programs, platform_programs_shared, platform_programs_none, children, meterdefinitions, records, records_empty (read empty where it was not, kept), records_partial (records not readable now, kept), children_unlabelled (a known child listed without its tenant label, kept), children_shrunk (a known child missing from one listing, kept until the next confirms), limitranges, tag_keys (the list of tag keys), resource_tags (showback could not be asked whether ledger entries take tags)."}, []string{"what"}),
		postF:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_post_failures_total", Help: "Failed calls to showback."}, []string{"kind"}),
		windows:     prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_windows_written_total", Help: "Compute windows posted."}),
		records:     prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_records_posted_total", Help: "Compute usage records posted."}),
		gapsC:       prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_window_gaps_total", Help: "Compute windows never written (child unreadable past the retry limit). Never zero-filled."}),
		revs:        prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_revisions_posted_total", Help: "Ledger revisions posted."}),
		extractF:    prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_extract_failures_total", Help: "Objects a MeterDefinition matched but whose quantity could not be read."}),
		metricsFB:   prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_pod_metrics_fallback_total", Help: "Snapshots that fell back to requests because pod metrics could not be read."}),
		samplesW:    prometheus.NewCounter(prometheus.CounterOpts{Name: "child_reader_samples_posted_total", Help: "One-minute utilization sample rows posted (a monitoring series, never rated)."}),
		samplesSkip: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_samples_skipped_total", Help: "One-minute samples not written, by reason: partial (the minute was covered by two holders of the lease, or part of it unsampled), dropped (showback unreachable past the late limit), refused (showback refused them). Never zero-filled."}, []string{"reason"}),
		reqDefaults: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "child_reader_request_defaults_children", Help: "Children by the state of the request defaults (requestDefaults on): applied (a LimitRange default is in use), none (the namespace has no LimitRange default), unreadable (the read was refused or failed: the last known defaults are kept, or none are applied and the figure is lower), several (more than one LimitRange of the namespace sets the same resource: the lowest is used, so the figure can be lower than what the parent reserved; also counted in applied)."}, []string{"state"}),
		visible:     prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "child_reader_use_figures_children", Help: "Children by how many of their running programs had a use figure in the last snapshot: all, some, none. Without a figure a program is counted on its requests. A child with nothing running, or whose snapshot failed, is in none of the three."}, []string{"visible"}),
		above:       prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "child_reader_use_above_requests", Help: "By how much the larger of request and use was above the request alone in the last snapshot, per tenant (useFigures report or bill): resource cpu in cores, memory in GiB."}, []string{"tenant", "resource"}),
		cut:         prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "child_reader_use_cut", Help: "Use of the last snapshot that was not counted because it was above a container's limit or the ceiling, per tenant: resource cpu in cores, memory in GiB."}, []string{"tenant", "resource"}),
		tagKeys:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_order_tag_keys", Help: "Keys of the published list of tag keys in use (orderTags on)."}),
		tagLedger:   prometheus.NewGauge(prometheus.GaugeOpts{Name: "child_reader_order_tags_on_ledger", Help: "1 while the tags of orders are also put on ledger entries (orderTags on and showback announces resourceTags), else 0."}),
		tagsLeft:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "child_reader_order_tags_left_out_total", Help: "Labels whose key is on the list of tag keys but that were not sent as a tag, counted at every snapshot, by reason: value (empty, too long or not text), too_many (more than the limit per order), refused (showback refused it on a ledger entry, which was sent without tags; compute records carry it)."}, []string{"reason"}),
	}
	if reg != nil {
		reg.MustRegister(m.tagKeys, m.tagLedger, m.tagsLeft, m.cut, m.above, m.visible, m.samplesW, m.samplesSkip, m.polls, m.children, m.defs, m.defsInvalid, m.refreshF, m.postF, m.windows, m.records, m.gapsC, m.revs, m.extractF, m.metricsFB, m.reqDefaults)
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

func (m *Metrics) setRequestDefaults(applied, none, unreadable, several int) {
	m.reqDefaults.WithLabelValues("applied").Set(float64(applied))
	m.reqDefaults.WithLabelValues("none").Set(float64(none))
	m.reqDefaults.WithLabelValues("unreadable").Set(float64(unreadable))
	m.reqDefaults.WithLabelValues("several").Set(float64(several))
}

func (m *Metrics) setVisible(n map[string]int) {
	for state, v := range n {
		m.visible.WithLabelValues(state).Set(float64(v))
	}
}

func (m *Metrics) setAbove(above, cut map[string][2]float64) {
	for vec, byTenant := range map[*prometheus.GaugeVec]map[string][2]float64{m.above: above, m.cut: cut} {
		vec.Reset()
		for tenant, v := range byTenant {
			vec.WithLabelValues(tenant, "cpu").Set(v[0])
			vec.WithLabelValues(tenant, "memory").Set(v[1])
		}
	}
}

func (m *Metrics) setOrderTags(keys int, ledger bool) {
	m.tagKeys.Set(float64(keys))
	v := 0.
	if ledger {
		v = 1
	}
	m.tagLedger.Set(v)
}

func (m *Metrics) orderTagsLeft(reason string, n int) {
	m.tagsLeft.WithLabelValues(reason).Add(float64(n))
}
