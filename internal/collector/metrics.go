package collector

import (
	"encoding/json"
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
)

// Metrics are the collector's counters, registered on the controller-runtime metrics
// registry (served at :8080/metrics).
type Metrics struct {
	Collections     *prometheus.CounterVec
	Failures        *prometheus.CounterVec
	Records         *prometheus.CounterVec
	Gaps            *prometheus.CounterVec
	Filled          *prometheus.CounterVec
	OpenGaps        *prometheus.GaugeVec
	LastSuccess     *prometheus.GaugeVec
	Skipped         *prometheus.CounterVec
	DiscoveryErrors prometheus.Counter

	CredentialMode  *prometheus.GaugeVec
	AdminReads      *prometheus.CounterVec
	KubeconfigReads *prometheus.CounterVec
	Bootstraps      *prometheus.CounterVec
	ReaderCall      *prometheus.GaugeVec
	Forbidden       *prometheus.CounterVec

	HostSignal      *prometheus.GaugeVec
	Reported        *prometheus.GaugeVec
	IntegrityFlag   *prometheus.GaugeVec
	Implausible     *prometheus.CounterVec
	IntegrityErrors *prometheus.CounterVec

	HealthWrites    *prometheus.CounterVec
	HealthRows      prometheus.Counter
	HealthLastWrite prometheus.Gauge
	HealthGaps      prometheus.Counter
	HealthStatus    *prometheus.GaugeVec
	HealthCatalog   *prometheus.CounterVec

	TagsNotSent       *prometheus.GaugeVec
	Instance          *prometheus.GaugeVec
	Resources         *prometheus.GaugeVec
	OverLimit         *prometheus.GaugeVec
	Held              *prometheus.GaugeVec
	SentWhole         *prometheus.CounterVec
	NotDelivered      *prometheus.CounterVec
	ListExceedsTotal  *prometheus.CounterVec
	WindowStoreErrors *prometheus.CounterVec
	Events            *prometheus.CounterVec

	SamplesPosted  prometheus.Counter
	SamplesSkipped *prometheus.CounterVec
}

// NewMetrics creates and registers the metrics.
func NewMetrics(reg prometheus.Registerer) *Metrics {
	l := []string{"tenant", "namespace", "vcluster"}
	m := &Metrics{
		Collections: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_collections_total",
			Help: "Collection attempts per child, by result (success, partial, failed).",
		}, append(l, "result")),
		Failures: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_failures_total",
			Help: "Failed or partial collection attempts per child, by reason.",
		}, append(l, "reason")),
		Records: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_records_posted_total",
			Help: "Usage records accepted by showback, per child (re-sent records count again; showback deduplicates them).",
		}, l),
		Filled: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_windows_filled_total",
			Help: "Past windows without figures, per project and service: recorded in full (complete), with the least that is certain (minimum), given up (final), or not filled because another process or release may have measured them (unknown).",
		}, []string{"tenant", "namespace", "vcluster", "how"}),
		OpenGaps: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_windows_open",
			Help: "Past windows without figures for at least one project and service that are still to be filled.",
		}, []string{"tenant", "namespace", "vcluster"}),
		Gaps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_window_gaps_total",
			Help: "Usage windows that ended without a complete collection, per child: missed (nothing written) or partial (some metrics missing).",
		}, append(l, "kind")),
		LastSuccess: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_last_success_timestamp_seconds",
			Help: "Unix time of the last complete collection per child.",
		}, l),
		Skipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_namespaces_skipped_total",
			Help: "Tenant namespaces skipped by discovery, by reason.",
		}, []string{"namespace", "reason"}),
		DiscoveryErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cmp_usage_collector_discovery_errors_total",
			Help: "Ticks on which discovery failed (nothing collected).",
		}),
		CredentialMode: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_credential_mode",
			Help: "1 for the credential mode of a child's last attempt: reader, admin-bootstrap (the admin openrc was read to (re)create the reader) or failed.",
		}, append(l, "mode")),
		AdminReads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_admin_credential_reads_total",
			Help: "Times the child's admin openrc was read, by cause (missing, invalid, rotation). Zero in steady state.",
		}, append(l, "cause")),
		KubeconfigReads: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_kubeconfig_reads_total",
			Help: "Times the child's vcluster kubeconfig was read (the child opened), by cause (missing, invalid, rotation; instance: to read the blueprint instance; event: to write Events about it). Zero in steady state: the reader credential lives in the parent.",
		}, append(l, "cause")),
		Bootstraps: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_reader_bootstraps_total",
			Help: "Successful reader (re)creations, by cause (missing, invalid, rotation).",
		}, append(l, "cause")),
		ReaderCall: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_reader_call_allowed",
			Help: "The reader's call matrix, probed after each bootstrap: 1 allowed, 0 refused.",
		}, append(l, "call")),
		Forbidden: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_reader_forbidden_total",
			Help: "Calls refused to the reader by policy during collection (the admin-only capacity calls): those rows are not written.",
		}, append(l, "call")),
		HostSignal: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_integrity_host",
			Help: "Host-side signals of a child (what the tenant cannot alter): compute pods, their CPU/memory, backing PVC capacity.",
		}, append(l, "signal")),
		Reported: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_integrity_reported",
			Help: "What the child's OpenStack reported in the last cross-checked window (sums over projects).",
		}, append(l, "metric")),
		IntegrityFlag: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_integrity_flagged",
			Help: "1 when a check has been implausible for integrity.consecutiveWindows windows in a row. A flag, never a billing change.",
		}, append(l, "check")),
		Implausible: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_integrity_implausible_windows_total",
			Help: "Windows in which a check was implausible (before debouncing).",
		}, append(l, "check")),
		IntegrityErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_integrity_errors_total",
			Help: "Windows in which the host-side signals could not be read.",
		}, l),
		HealthWrites: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_health_writes_total",
			Help: "Health window writes to ClickHouse, by result (success, failed) and failure reason (clickhouse_unreachable, clickhouse_refused, clickhouse_bootstrap, discovery_failed).",
		}, []string{"result", "reason"}),
		HealthRows: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cmp_usage_collector_health_rows_written_total",
			Help: "Health rows accepted by ClickHouse.",
		}),
		HealthLastWrite: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_health_last_write_timestamp_seconds",
			Help: "Unix time of the last successful health write.",
		}),
		HealthGaps: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cmp_usage_collector_health_window_gaps_total",
			Help: "Health windows that ended without a successful write.",
		}),
		HealthStatus: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_health_status",
			Help: "1 for each tenant component's status in the last written health window (component _service is the worst of them).",
		}, []string{"tenant", "component", "status"}),
		HealthCatalog: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_health_catalog_unavailable_total",
			Help: "Health evaluations of an install whose catalog could not be read (its expected components are written Unknown), by reason.",
		}, append(l, "reason")),
		TagsNotSent: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_tags_not_sent",
			Help: "Tags left out of the usage records in the last collection, by reason (reserved, key, value, duplicate, too_many).",
		}, append(l, "reason")),
		Instance: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_instance",
			Help: "1 for what is known of the blueprint instance: known, none, ambiguous, refused or unknown (with records per resource its windows are held).",
		}, append(l, "state")),
		Resources: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_resources",
			Help: "Servers, volumes, snapshots and floating IPs with records of their own in the last collection.",
		}, l),
		OverLimit: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_parts_over_limit",
			Help: "Totals of a project and service recorded as a whole because the tenant has more resources than the maximum.",
		}, l),
		Held: prometheus.NewGaugeVec(prometheus.GaugeOpts{
			Name: "cmp_usage_collector_held_parts",
			Help: "Measured totals (one project, service and window each) waiting for their tags or their instance.",
		}, l),
		SentWhole: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_parts_sent_whole_total",
			Help: "Held totals sent whole on their project because the tags of their resources could not be read in time. No usage is missing.",
		}, l),
		NotDelivered: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_parts_not_delivered_total",
			Help: "Held totals lost (no room to keep them while showback did not take them, or stored content that does not decode): usage missing from the costs.",
		}, l),
		ListExceedsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_list_exceeds_total_total",
			Help: "Times the listed resources added up to more than the project's total, by service. In the current window the list counts; for a held window the total stays whole.",
		}, append(l, "service")),
		WindowStoreErrors: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_window_store_errors_total",
			Help: "Times the held windows could not be read or stored, or another process had stored them.",
		}, l),
		Events: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_events_total",
			Help: "Events about the blueprint instance, by result (written, refused, failed).",
		}, append(l, "result")),
		SamplesPosted: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "cmp_usage_collector_samples_posted_total",
			Help: "One-minute utilization sample rows posted (a monitoring series showback never rates).",
		}),
		SamplesSkipped: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "cmp_usage_collector_samples_skipped_total",
			Help: "One-minute samples of an install not written, by reason: no_reader (the usage loop has not bootstrapped its credential yet), invalid_credential, partial (a project could not be read: a sum missing one would mislead), failed, refused, overrun (the previous pass was still running). Never zero-filled.",
		}, append(l, "reason")),
	}
	if reg != nil {
		reg.MustRegister(m.Collections, m.Failures, m.Records, m.Gaps, m.Filled, m.OpenGaps, m.LastSuccess, m.Skipped, m.DiscoveryErrors,
			m.CredentialMode, m.AdminReads, m.KubeconfigReads, m.Bootstraps, m.ReaderCall, m.Forbidden,
			m.HostSignal, m.Reported, m.IntegrityFlag, m.Implausible, m.IntegrityErrors,
			m.HealthWrites, m.HealthRows, m.HealthLastWrite, m.HealthGaps, m.HealthStatus, m.HealthCatalog, m.SamplesPosted, m.SamplesSkipped,
			m.TagsNotSent, m.Instance, m.Resources, m.OverLimit, m.Held, m.SentWhole, m.NotDelivered, m.ListExceedsTotal, m.WindowStoreErrors, m.Events)
	}
	return m
}

// StatusHandler serves the per-install state as JSON. It carries no credential and no usage
// value, only what was attempted and how it ended.
func (c *Collector) StatusHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		out := map[string]any{"installs": c.Status()}
		if hs := c.HealthStatus(); hs != nil {
			out["health"] = hs
		}
		_ = json.NewEncoder(w).Encode(out)
	})
}
