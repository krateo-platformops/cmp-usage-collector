// Package sandbox meters sandbox run namespaces on the host cluster: the platform tests a
// blueprint in a namespace it creates and stamps, and that namespace's requests are reported under
// the tenant the platform stamped on it (source host-meter), attributed to the blueprint the stamp
// names only when the chart digest it carries is the blueprint record's approved digest.
//
// This is the only thing the collector reads from the host cluster's own pods. Tenant children
// are read through the child reader (package childreader), never through the host.
package sandbox

import (
	"context"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/childreader"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// Sandbox run namespaces. The platform (Kyverno's background controller) creates them, stamps
// them, and refuses every other identity the stamps (the sandbox namespace guard), so the labels
// and annotations below are as trustworthy as krateo.io/tenant-user is on a tenant namespace.
const (
	// RunLabel marks a sandbox run namespace. It is the recognition rule, not the namespace name.
	RunLabel = "krateo.io/sandbox-run-id"
	// BlueprintLabel names the blueprint (the blueprint record name) the run tests.
	BlueprintLabel = "krateo.io/sandbox-blueprint"
	// TenantAnnotation is the tenant the run's usage is reported under.
	TenantAnnotation = "krateo.io/tenant-username"
	// ChartDigestAnnotation is the chart digest the run installs, set at creation from the
	// blueprint record and immutable afterwards.
	ChartDigestAnnotation = "krateo.io/chart-digest"
)

// Reasons a run namespace is refused attribution to its blueprint.
const (
	RefusedAbsent    = "absent"
	RefusedMalformed = "malformed"
	RefusedMismatch  = "mismatch"
)

// Run is what is read of one sandbox run namespace.
type Run struct {
	Tenant    string
	Blueprint string
	// Digest is the krateo.io/chart-digest annotation, verbatim ("" when absent).
	Digest string
}

// Verdict decides where a run's usage goes.
type Verdict struct {
	Blueprint string
	// Skip: metered elsewhere (an adapter-metered blueprint).
	Skip bool
}

// Decide attributes a run to its blueprint only if the namespace's chart digest equals the
// blueprint record's approved.digest; anything else (no digest, a malformed one, another digest,
// no approved digest to compare with) is billed as _unattributed, never dropped. refused is the
// reason, empty on a match.
func Decide(run Run, records map[string]blueprintindex.Record) (v Verdict, refused string) {
	switch {
	case run.Digest == "":
		refused = RefusedAbsent
	case !blueprintindex.ValidDigest(run.Digest):
		refused = RefusedMalformed
	default:
		rec, ok := records[run.Blueprint]
		if !ok || run.Blueprint == "" || rec.Approved == "" || rec.Approved != run.Digest {
			refused = RefusedMismatch
		}
	}
	if refused != "" {
		return Verdict{Blueprint: childreader.BlueprintUnattributed}, refused
	}
	if records[run.Blueprint].Metering == blueprintindex.ModeAdapter {
		return Verdict{Skip: true}, ""
	}
	return Verdict{Blueprint: run.Blueprint}, ""
}

// Cluster is what the meter reads from the host cluster. Read-only by construction.
type Cluster interface {
	Runs(ctx context.Context) (map[string]Run, error)
	Records(ctx context.Context) (map[string]blueprintindex.Record, error)
	Pods(ctx context.Context, namespaces []string) ([]corev1.Pod, error)
	PVCs(ctx context.Context, namespaces []string) ([]corev1.PersistentVolumeClaim, error)
}

// Sink is where records go (showback.Client).
type Sink interface {
	Post(ctx context.Context, records []showback.UsageRecord) error
}

// Config configures the meter.
type Config struct {
	Org, Source string
	// Interval is the usage window; Grace and MaxLate close it as in childreader.Accumulator.
	Interval, Poll, Grace, MaxLate time.Duration
	// Metrics is the emitted set (compute.cpu, compute.memory, storage.pvc).
	Metrics map[string]bool
	DryRun  bool
	// Since is the instant this process became the sampler (it acquired the lease): nothing before it is this process's to account
	// for, so its pieces and the previous holder's are disjoint. Zero: no bound.
	Since time.Time
	// Tenure is this process's tenure of the Lease (see childreader.Config.Tenure). nil: no Lease.
	Tenure *showback.Tenure
}

// Runner meters the sandbox runs.
type Runner struct {
	Cfg     Config
	Cluster Cluster
	Sink    Sink
	Log     logr.Logger
	Metrics *Metrics
	Now     func() time.Time

	accs    map[string]*childreader.Accumulator // by tenant
	refused map[string]struct{}
}

// Metrics are the meter's counters.
type Metrics struct {
	refusedC *prometheus.CounterVec
	failC    *prometheus.CounterVec
	records  prometheus.Counter
}

// NewMetrics registers the counters on reg (nil registers nothing).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		refusedC: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_sandbox_refused_total", Help: "Sandbox run namespaces whose chart digest is not the blueprint's approved digest (billed as _unattributed), once per namespace and reason."}, []string{"reason"}),
		failC:    prometheus.NewCounterVec(prometheus.CounterOpts{Name: "host_meter_sandbox_failures_total", Help: "Failed reads of the host cluster or posts to showback."}, []string{"what"}),
		records:  prometheus.NewCounter(prometheus.CounterOpts{Name: "host_meter_sandbox_records_posted_total", Help: "Sandbox usage records posted."}),
	}
	if reg != nil {
		reg.MustRegister(m.refusedC, m.failC, m.records)
	}
	return m
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

// FlushTimeout bounds the final post of Start; the chart's terminationGracePeriodSeconds must
// cover it.
const FlushTimeout = 20 * time.Second

// Start runs until ctx ends, ticking every Poll. When ctx ends it posts every window it holds a
// sample of, the open one included (Flush), so a restart never takes a measured window with it.
func (r *Runner) Start(ctx context.Context) {
	t := time.NewTicker(r.Cfg.Poll)
	defer t.Stop()
	for {
		r.Tick(ctx)
		select {
		case <-ctx.Done():
			fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), FlushTimeout)
			defer cancel()
			r.Flush(fctx)
			return
		case <-t.C:
		}
	}
}

// Tick samples the run namespaces once and posts every window that is due.
func (r *Runner) Tick(ctx context.Context) {
	now := r.now()
	if r.accs == nil {
		r.accs, r.refused = map[string]*childreader.Accumulator{}, map[string]struct{}{}
	}
	if err := r.sample(ctx, now); err != nil {
		r.Metrics.failC.WithLabelValues("read").Inc()
		r.Log.Error(err, "sandbox read failed; nothing is written for a span that cannot be read")
	}
	r.closeDue(ctx, now)
}

func (r *Runner) sample(ctx context.Context, now time.Time) error {
	runs, err := r.Cluster.Runs(ctx)
	if err != nil {
		return fmt.Errorf("sandbox namespaces: %w", err)
	}
	if len(runs) == 0 {
		return nil
	}
	records, err := r.Cluster.Records(ctx)
	if err != nil {
		return fmt.Errorf("records: %w", err)
	}
	names := make([]string, 0, len(runs))
	for ns := range runs {
		names = append(names, ns)
	}
	sort.Strings(names)
	verdicts := r.verdicts(names, runs, records)
	pods, err := r.Cluster.Pods(ctx, names)
	if err != nil {
		return fmt.Errorf("pods: %w", err)
	}
	pvcs, err := r.Cluster.PVCs(ctx, names)
	if err != nil {
		return fmt.Errorf("pvcs: %w", err)
	}
	type sample struct {
		pods []childreader.PodObs
		pvcs []childreader.PVCObs
	}
	by := map[string]*sample{}
	get := func(tenant string) *sample {
		if by[tenant] == nil {
			by[tenant] = &sample{}
		}
		return by[tenant]
	}
	for i := range pods {
		p := &pods[i]
		v := verdicts[p.Namespace]
		if v.Skip || p.Status.Phase != corev1.PodRunning {
			continue
		}
		cpu, mem := requests(p)
		var start time.Time
		if p.Status.StartTime != nil {
			start = p.Status.StartTime.UTC()
		}
		s := get(runs[p.Namespace].Tenant)
		s.pods = append(s.pods, childreader.PodObs{Bucket: bucket(p.Namespace, v), Start: start, CPU: cpu, MemGiB: mem})
	}
	for i := range pvcs {
		c := &pvcs[i]
		v := verdicts[c.Namespace]
		q, ok := c.Status.Capacity[corev1.ResourceStorage]
		if v.Skip || c.Status.Phase != corev1.ClaimBound || !ok {
			continue
		}
		class := "default"
		if c.Spec.StorageClassName != nil && *c.Spec.StorageClassName != "" {
			class = *c.Spec.StorageClassName
		}
		s := get(runs[c.Namespace].Tenant)
		s.pvcs = append(s.pvcs, childreader.PVCObs{Bucket: bucket(c.Namespace, v), Class: class, Start: c.CreationTimestamp.UTC(), GiB: float64(q.Value()) / (1 << 30)})
	}
	// Every tenant seen so far is sampled, so a run that ended still closes its windows.
	for _, run := range runs {
		get(run.Tenant)
	}
	for tenant := range r.accs {
		get(tenant)
	}
	for tenant, s := range by {
		a := r.accs[tenant]
		if a == nil {
			a = childreader.NewAccumulator(r.Cfg.Interval, r.Cfg.Poll)
			a.NotBefore = r.Cfg.Since
			r.accs[tenant] = a
		}
		a.Add(now, s.pods, s.pvcs)
	}
	return nil
}

func bucket(ns string, v Verdict) childreader.Bucket {
	return childreader.Bucket{Blueprint: v.Blueprint, Scope: ns + "/" + v.Blueprint}
}

func requests(p *corev1.Pod) (cpu, memGiB float64) {
	// Regular containers only: init and ephemeral containers are not billed.
	for _, c := range p.Spec.Containers {
		cpu += c.Resources.Requests.Cpu().AsApproximateFloat64()
		memGiB += float64(c.Resources.Requests.Memory().Value()) / (1 << 30)
	}
	return cpu, memGiB
}

// verdicts decides every run namespace, counts and logs each refusal once per (namespace,
// reason), and forgets the namespaces that are gone.
func (r *Runner) verdicts(names []string, runs map[string]Run, records map[string]blueprintindex.Record) map[string]Verdict {
	out := make(map[string]Verdict, len(runs))
	live := map[string]struct{}{}
	for _, ns := range names {
		v, refused := Decide(runs[ns], records)
		out[ns] = v
		if refused == "" {
			continue
		}
		key := ns + "\x00" + refused
		live[key] = struct{}{}
		if _, done := r.refused[key]; done {
			continue
		}
		r.refused[key] = struct{}{}
		r.Metrics.refusedC.WithLabelValues(refused).Inc()
		r.Log.Info("sandbox run namespace not attributed to its blueprint; usage billed as _unattributed",
			"namespace", ns, "blueprint", runs[ns].Blueprint, "reason", refused, "chartDigest", clip(runs[ns].Digest))
	}
	for key := range r.refused {
		if _, ok := live[key]; !ok {
			delete(r.refused, key)
		}
	}
	return out
}

func clip(s string) string {
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}

// Flush posts every window the meter holds a sample of, whether or not it has ended or its grace
// has passed. A window is posted under a deterministic id, so a successor that posts the same
// window later replaces it (last write wins) and nothing doubles.
func (r *Runner) Flush(ctx context.Context) {
	tenants := make([]string, 0, len(r.accs))
	for t := range r.accs {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	for _, tenant := range tenants {
		r.post(ctx, tenant, r.accs[tenant].Drain())
	}
}

func (r *Runner) closeDue(ctx context.Context, now time.Time) {
	tenants := make([]string, 0, len(r.accs))
	for t := range r.accs {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	for _, tenant := range tenants {
		closed, _ := r.accs[tenant].Take(now, r.Cfg.Grace, r.Cfg.MaxLate)
		r.post(ctx, tenant, closed)
	}
}

func (r *Runner) post(ctx context.Context, tenant string, closed []childreader.Closed) {
	for _, c := range closed {
		var recs []showback.UsageRecord
		for _, rec := range childreader.UsageRecords(c, r.Cfg.Org, r.Cfg.Source, tenant) {
			if r.Cfg.Metrics[rec.Metric] {
				recs = append(recs, rec)
			}
		}
		childreader.StampTenure(recs, r.Cfg.Tenure)
		if r.Cfg.DryRun {
			r.Log.Info("dry-run window", "tenant", tenant, "windowStart", c.Start, "records", len(recs))
			continue
		}
		if err := r.Sink.Post(ctx, recs); err != nil {
			r.Metrics.failC.WithLabelValues("post").Inc()
			r.Log.Error(err, "sandbox window not posted", "tenant", tenant, "windowStart", c.Start)
			continue
		}
		r.Metrics.records.Add(float64(len(recs)))
	}
}

// Kube is the Cluster backed by a Kubernetes API reader. Every call is a read.
type Kube struct {
	Reader         client.Reader
	IndexNamespace string
	// IndexOff: the records are not read at all; every run is then billed as _unattributed.
	IndexOff bool
}

// Runs lists the sandbox run namespaces (label krateo.io/sandbox-run-id). One without a tenant
// annotation has no tenant to report under and is not metered.
func (k *Kube) Runs(ctx context.Context) (map[string]Run, error) {
	var l corev1.NamespaceList
	if err := k.Reader.List(ctx, &l, client.HasLabels{RunLabel}); err != nil {
		return nil, err
	}
	out := map[string]Run{}
	for _, ns := range l.Items {
		if t := ns.Annotations[TenantAnnotation]; t != "" {
			out[ns.Name] = Run{Tenant: t, Blueprint: ns.Labels[BlueprintLabel], Digest: ns.Annotations[ChartDigestAnnotation]}
		}
	}
	return out, nil
}

// Records reads the blueprint records, uncached on every call: the attribution of a run is never
// decided on a stale approved.digest.
func (k *Kube) Records(ctx context.Context) (map[string]blueprintindex.Record, error) {
	if k.IndexOff {
		return map[string]blueprintindex.Record{}, nil
	}
	ns := k.IndexNamespace
	if ns == "" {
		ns = blueprintindex.Namespace
	}
	var l corev1.ConfigMapList
	if err := k.Reader.List(ctx, &l, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	out := map[string]blueprintindex.Record{}
	for i := range l.Items {
		if len(l.Items[i].Name) > len(blueprintindex.RecordPrefix) && l.Items[i].Name[:len(blueprintindex.RecordPrefix)] == blueprintindex.RecordPrefix {
			out[l.Items[i].Name[len(blueprintindex.RecordPrefix):]] = blueprintindex.ParseRecord(&l.Items[i])
		}
	}
	return out, nil
}

// Pods lists the pods of the namespaces.
func (k *Kube) Pods(ctx context.Context, namespaces []string) ([]corev1.Pod, error) {
	var out []corev1.Pod
	for _, ns := range namespaces {
		var l corev1.PodList
		if err := k.Reader.List(ctx, &l, client.InNamespace(ns)); err != nil {
			return nil, fmt.Errorf("namespace %s: %w", ns, err)
		}
		out = append(out, l.Items...)
	}
	return out, nil
}

// PVCs lists the PersistentVolumeClaims of the namespaces.
func (k *Kube) PVCs(ctx context.Context, namespaces []string) ([]corev1.PersistentVolumeClaim, error) {
	var out []corev1.PersistentVolumeClaim
	for _, ns := range namespaces {
		var l corev1.PersistentVolumeClaimList
		if err := k.Reader.List(ctx, &l, client.InNamespace(ns)); err != nil {
			return nil, fmt.Errorf("namespace %s: %w", ns, err)
		}
		out = append(out, l.Items...)
	}
	return out, nil
}
