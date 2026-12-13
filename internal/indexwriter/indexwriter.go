// Package indexwriter builds the parent-side blueprint image index (package blueprintindex).
//
// An entry is admitted only for a blueprint record's approved.digest, from two sources (and a
// third, platform.go, for the one reserved platform entry, which never has a record):
//
//  1. the CompositionDefinition's status.chartImages for exactly that chart digest (the images
//     the chart renders with its defaults), behind the ChartImagesSource interface;
//  2. the imageIDs the host kubelet reported for pods in the blueprint's sandbox run
//     namespaces (bp-sbx-<runId>, annotated krateo.io/blueprint, labelled
//     krateo.io/sandbox-run-id): the ground truth of what actually ran.
//
// The index is append-only. Writes are restricted to this component's identity by a separate
// admission policy; this package only ever adds digests.
package indexwriter

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// Sandbox run namespaces.
const (
	SandboxNamespacePrefix = "bp-sbx-"
	SandboxRunLabel        = "krateo.io/sandbox-run-id"
	SandboxBlueprintAnnot  = "krateo.io/blueprint"

	// MaxEntryBytes caps one ConfigMap (the API limit is 1 MiB): an entry that would exceed it
	// is refused, not truncated.
	MaxEntryBytes = 900 * 1024
)

// ImageRef is one image of a rendered chart. Digest is empty when the ref is tag-only.
type ImageRef struct {
	Ref    string
	Digest string
}

// ChartImages is the shape core-provider publishes in a CompositionDefinition's
// status.chartImages: the images of the chart at ChartDigest rendered with its defaults
// (containers and initContainers), sorted and deduplicated by ref.
type ChartImages struct {
	ChartDigest  string
	RenderedWith string
	Images       []ImageRef
}

// ChartImagesSource yields, per blueprint name, the published chart images (one per
// CompositionDefinition that carries them).
type ChartImagesSource interface {
	ChartImages(ctx context.Context) (map[string][]ChartImages, error)
}

// Metrics counts what the writer admitted and refused.
type Metrics struct {
	admitted *prometheus.CounterVec
	refused  *prometheus.CounterVec
	// lastProjectionRead is when a tenant's composition image projection was last read from the parent.
	lastProjectionRead *prometheus.GaugeVec
	// platformReads counts reads of the platform source by result; platformMissing is the last
	// missingImageID it reported (above 0: the platform entry is partial).
	platformReads   *prometheus.CounterVec
	platformMissing prometheus.Gauge
	platformStale   prometheus.Gauge
}

// NewMetrics registers the counters on reg (nil registers nothing).
func NewMetrics(reg prometheus.Registerer) *Metrics {
	m := &Metrics{
		admitted:           prometheus.NewCounterVec(prometheus.CounterOpts{Name: "index_writer_digests_admitted_total", Help: "Image digests appended to the index."}, []string{"source"}),
		refused:            prometheus.NewCounterVec(prometheus.CounterOpts{Name: "index_writer_refused_total", Help: "Observations not admitted."}, []string{"reason"}),
		lastProjectionRead: prometheus.NewGaugeVec(prometheus.GaugeOpts{Name: "composition_images_projection_last_read_timestamp_seconds", Help: "Unix time the tenant's composition image projection was last read from the parent for image claims."}, []string{"tenant"}),
		platformReads:      prometheus.NewCounterVec(prometheus.CounterOpts{Name: "index_writer_platform_reads_total", Help: "Reads of the platform source by result (ok, stale, object_missing, field_absent, empty, error). Anything but ok leaves the previous platform entry unchanged."}, []string{"result"}),
		platformMissing:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "index_writer_platform_missing_image_id", Help: "missingImageID of the last platform source read: containers whose pod reported no imageID. Above 0 the platform entry is partial."}),
		platformStale:      prometheus.NewGauge(prometheus.GaugeOpts{Name: "index_writer_platform_stale", Help: "1 when the enabled platform source has no fresh data: the field is listed in status.unrefreshedFields, or the field or object is absent. The previous platform entry is kept and may be out of date."}),
	}
	if reg != nil {
		reg.MustRegister(m.admitted, m.refused, m.lastProjectionRead, m.platformReads, m.platformMissing, m.platformStale)
	}
	return m
}

// Writer is one reconciliation of the index.
type Writer struct {
	Client client.Client
	Charts ChartImagesSource
	// Platform, when set, feeds the entry named PlatformBlueprint from the platform source
	// and switches that name off for the record and sandbox sources: it never needs a record.
	Platform PlatformSource
	// PlatformBlueprint names the platform entry (the meter's hostMeter.platformBlueprint).
	PlatformBlueprint string
	// Namespace holds the records and the index (default blueprintindex.Namespace).
	Namespace string
	// RolloutNamespace and RolloutName locate the blueprint rollout ConfigMap, whose
	// <name>.tested-digest says which chart digest the sandbox test ran against.
	RolloutNamespace, RolloutName string
	Log                           logr.Logger
	Metrics                       *Metrics
	lastSkip                      string
	// StaleRepeat is how often the stale marker line repeats while stale (default one minute);
	// Now is the clock (default time.Now).
	StaleRepeat           time.Duration
	Now                   func() time.Time
	staleKnown, staleLast bool
	staleLogged           time.Time
}

type record struct {
	approved, tested string
	// metering is the record's approved.metering (adapter | host; absent is host). Never the
	// pending submission's chart.metering: only what was approved is indexed.
	metering string
}

func (w *Writer) ns() string {
	if w.Namespace != "" {
		return w.Namespace
	}
	return blueprintindex.Namespace
}

// admission is what one pass may add to one blueprint: image digests, by source.
type admission struct {
	chart   map[string]struct{}
	sandbox map[string]struct{}
}

// Reconcile runs one pass: read the records, gather what is admissible, append it.
func (w *Writer) Reconcile(ctx context.Context) error {
	records, err := w.records(ctx)
	if err != nil {
		return err
	}
	if err := w.addTested(ctx, records); err != nil {
		return err
	}
	adm := map[string]*admission{}
	get := func(bp string) *admission {
		if adm[bp] == nil {
			adm[bp] = &admission{chart: map[string]struct{}{}, sandbox: map[string]struct{}{}}
		}
		return adm[bp]
	}

	var errs []error
	// The platform name belongs to the platform source alone: a record, a CD labelled with it or
	// a sandbox run naming it is refused, so nothing else can write the free bucket.
	reserved := ""
	if w.Platform != nil {
		reserved = w.PlatformBlueprint
	}
	if w.Charts != nil {
		charts, err := w.Charts.ChartImages(ctx)
		if err != nil {
			errs = append(errs, fmt.Errorf("chart images: %w", err))
		}
		for bp, cis := range charts {
			for _, ci := range cis {
				rec, ok := records[bp]
				switch {
				case reserved != "" && bp == reserved:
					w.Metrics.refused.WithLabelValues("platform_name_reserved").Inc()
				case !ok || rec.approved == "":
					w.Metrics.refused.WithLabelValues("no_approved_record").Inc()
				case ci.ChartDigest != rec.approved:
					// Not the approved chart: never indexed.
					w.Metrics.refused.WithLabelValues("chart_digest_not_approved").Inc()
				default:
					for _, im := range ci.Images {
						d := im.Digest
						if d == "" {
							d, _ = blueprintindex.ParseImageID(im.Ref)
						}
						if !blueprintindex.ValidDigest(d) {
							// A tag proves nothing: it is mutable and resolving it needs the registry.
							w.Metrics.refused.WithLabelValues("tag_only_image").Inc()
							continue
						}
						get(bp).chart[d] = struct{}{}
					}
				}
			}
		}
	}
	if err := w.observeSandboxes(ctx, records, reserved, get); err != nil {
		errs = append(errs, fmt.Errorf("sandboxes: %w", err))
	}

	names := make([]string, 0, len(adm))
	for bp := range adm {
		names = append(names, bp)
	}
	sort.Strings(names)
	for _, bp := range names {
		rec := records[bp]
		if rec.approved == "" {
			continue
		}
		if err := w.apply(ctx, bp, rec.approved, rec.metering, adm[bp], false); err != nil {
			errs = append(errs, fmt.Errorf("blueprint %s: %w", bp, err))
		}
	}
	if w.Platform != nil && w.PlatformBlueprint != "" {
		if err := w.reconcilePlatform(ctx); err != nil {
			errs = append(errs, fmt.Errorf("platform %s: %w", w.PlatformBlueprint, err))
		}
	}
	return errors.Join(errs...)
}

func (w *Writer) records(ctx context.Context) (map[string]record, error) {
	var l corev1.ConfigMapList
	if err := w.Client.List(ctx, &l, client.InNamespace(w.ns())); err != nil {
		return nil, fmt.Errorf("list records: %w", err)
	}
	out := map[string]record{}
	for _, cm := range l.Items {
		name, ok := strings.CutPrefix(cm.Name, blueprintindex.RecordPrefix)
		if !ok {
			continue
		}
		pr := blueprintindex.ParseRecord(&cm)
		rec := record{approved: pr.Approved, metering: pr.Metering}
		out[name] = rec
	}
	return out, nil
}

func (w *Writer) observeSandboxes(ctx context.Context, records map[string]record, reserved string, get func(string) *admission) error {
	var nss corev1.NamespaceList
	if err := w.Client.List(ctx, &nss, client.HasLabels{SandboxRunLabel}); err != nil {
		return err
	}
	for _, ns := range nss.Items {
		if !strings.HasPrefix(ns.Name, SandboxNamespacePrefix) {
			continue
		}
		bp := ns.Annotations[SandboxBlueprintAnnot]
		rec, ok := records[bp]
		switch {
		case reserved != "" && bp == reserved:
			w.Metrics.refused.WithLabelValues("platform_name_reserved").Inc()
			continue
		case bp == "" || !ok || rec.approved == "":
			w.Metrics.refused.WithLabelValues("sandbox_no_approved_record").Inc()
			continue
		case rec.tested != "" && rec.tested != rec.approved:
			// The sandbox test ran against another chart than the approved one.
			w.Metrics.refused.WithLabelValues("sandbox_tested_not_approved").Inc()
			continue
		}
		var pods corev1.PodList
		if err := w.Client.List(ctx, &pods, client.InNamespace(ns.Name)); err != nil {
			return fmt.Errorf("namespace %s: %w", ns.Name, err)
		}
		for _, p := range pods.Items {
			statuses := append(append([]corev1.ContainerStatus{}, p.Status.InitContainerStatuses...), p.Status.ContainerStatuses...)
			for _, cs := range statuses {
				if d, ok := blueprintindex.ParseImageID(cs.ImageID); ok {
					get(bp).sandbox[d] = struct{}{}
				}
			}
		}
	}
	return nil
}

// apply appends the admission to the blueprint's ConfigMap (create or update). It reads, merges
// and writes with the resourceVersion it read, so a concurrent writer is a conflict, not a lost
// update; it verifies the append-only invariant before writing.
// onlyNew admits only digests the entry does not hold under any key yet (the meter unions every
// key), so a new chart digest does not copy the whole set again and the entry stays small.
func (w *Writer) apply(ctx context.Context, bp, chartDigest, mode string, a *admission, onlyNew bool) error {
	name := blueprintindex.CMPrefix + bp
	cm := &corev1.ConfigMap{}
	exists := true
	if err := w.Client.Get(ctx, client.ObjectKey{Namespace: w.ns(), Name: name}, cm); err != nil {
		if !apierrors.IsNotFound(err) {
			return err
		}
		exists = false
		cm = &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: w.ns()}}
	}
	cur, err := blueprintindex.Decode(cm)
	if err != nil {
		return err
	}
	cur.Name = bp
	next := blueprintindex.NewBlueprint(bp)
	next.Mode = cur.Mode
	for cd, set := range cur.Charts {
		next.Merge(cd, keys(set))
	}
	if onlyNew {
		held := map[string]struct{}{}
		for _, set := range cur.Charts {
			for d := range set {
				held[d] = struct{}{}
			}
		}
		for d := range a.chart {
			if _, ok := held[d]; ok {
				delete(a.chart, d)
			}
		}
	}
	_, keyExists := cur.Charts[chartDigest]
	added := map[string]int{}
	added["chart"] = next.Merge(chartDigest, keys(a.chart))
	added["sandbox"] = next.Merge(chartDigest, keys(a.sandbox))
	modeChanged := next.Mode != mode
	next.Mode = mode

	if !next.Contains(cur) {
		return errors.New("append-only invariant violated; refusing to write")
	}
	if added["chart"]+added["sandbox"] == 0 && !modeChanged && exists && keyExists {
		return nil
	}
	if next.Size() > MaxEntryBytes {
		w.Metrics.refused.WithLabelValues("entry_over_size_cap").Inc()
		return fmt.Errorf("index entry would be %d bytes, over the %d cap; refused", next.Size(), MaxEntryBytes)
	}
	next.Encode(cm)
	if exists {
		err = w.Client.Update(ctx, cm)
	} else {
		err = w.Client.Create(ctx, cm)
	}
	if err != nil {
		return err
	}
	for src, n := range added {
		w.Metrics.admitted.WithLabelValues(src).Add(float64(n))
	}
	w.Log.Info("index appended", "blueprint", bp, "chartDigest", chartDigest, "fromChart", added["chart"], "fromSandbox", added["sandbox"], "mode", mode)
	return nil
}

func keys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// addTested fills record.tested from the rollout ConfigMap's <name>.tested-digest, which only
// the platform writes. A missing ConfigMap or key leaves it empty: the sandbox runs before its
// result is written, so an absent value must not block the observation.
func (w *Writer) addTested(ctx context.Context, records map[string]record) error {
	if w.RolloutName == "" {
		return nil
	}
	var cm corev1.ConfigMap
	if err := w.Client.Get(ctx, client.ObjectKey{Namespace: w.RolloutNamespace, Name: w.RolloutName}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("rollout record: %w", err)
	}
	for name, rec := range records {
		rec.tested = strings.TrimSpace(cm.Data[name+".tested-digest"])
		records[name] = rec
	}
	return nil
}

// reconcilePlatform appends the platform source's digests to the platform entry under the
// digest-set key, with metering host. It needs no record.
func (w *Writer) reconcilePlatform(ctx context.Context) error {
	pa, err := w.platform(ctx)
	if err != nil || pa == nil {
		return err
	}
	return w.apply(ctx, w.PlatformBlueprint, pa.key, blueprintindex.ModeHost,
		&admission{chart: pa.images, sandbox: map[string]struct{}{}}, true)
}
