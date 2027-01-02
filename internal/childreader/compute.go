package childreader

import (
	"maps"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// Labels read from child objects. They are tenant-writable claims: a forged composition id only
// moves cost between compositions of the same tenant.
const (
	CompositionIDLabel   = "krateo.io/composition-id"
	CompositionKindLabel = "krateo.io/composition-kind"
)

// Blueprint names the reader assigns itself.
const (
	BlueprintUnattributed = "_unattributed"
	// ResourceUnattributed is the resource id of usage no composition owns.
	ResourceUnattributed = "_unattributed"
)

// compInfo is what a composition id resolves to.
type compInfo struct {
	id, kind, version, blueprint string
	adapter                      bool
	known                        bool // the kind maps to a blueprint record
}

// resolver turns a pod or PVC into a Bucket.
type resolver struct {
	comps        map[string]compInfo // composition id -> info
	kinds        map[string]KindEntry
	platformNS   map[string]bool
	platformBP   string
	parentID     string
	parentVer    string
	parentExists bool
	ceiling      Ceiling
	// defaults is nil when requestDefaults is off (every figure is then what it always was).
	defaults *RequestDefaults
}

// bucket returns the bucket of an object in namespace ns carrying labels, and skip when the
// object belongs to an adapter-metered blueprint (its adapter is the bill, never this reader).
func (rs *resolver) bucket(ns string, labels map[string]string) (b Bucket, skip bool) {
	if rs.platformNS[ns] && rs.parentID != "" {
		// The child's own platform namespaces are the child composition itself.
		return Bucket{CompositionID: rs.parentID, Blueprint: rs.platformBP, Version: rs.parentVer}, false
	}
	id := labels[CompositionIDLabel]
	if id == "" {
		return Bucket{Blueprint: BlueprintUnattributed}, false
	}
	if ci, ok := rs.comps[id]; ok {
		if ci.adapter {
			return Bucket{}, true
		}
		if !ci.known {
			return Bucket{CompositionID: id, Blueprint: BlueprintUnattributed, Version: ci.version, Registry: "unknown"}, false
		}
		return Bucket{CompositionID: id, Blueprint: ci.blueprint, Version: ci.version}, false
	}
	// Not among the compositions the child lists: the composition-kind label through the same
	// Kind -> blueprint mapping, version unknown.
	if e, ok := rs.kinds[labels[CompositionKindLabel]]; ok {
		if e.Adapter {
			return Bucket{}, true
		}
		return Bucket{CompositionID: id, Blueprint: e.Blueprint, Registry: "unknown"}, false
	}
	return Bucket{Blueprint: BlueprintUnattributed}, false
}

// podLevel is the pod's CPU (cores) and memory (GiB): the sum of the regular containers'
// requests (init and ephemeral containers are ignored), and, when pod metrics are served and
// hold the pod, max(requested, used).
func podLevel(p *corev1.Pod, usage map[string]PodUsage, haveMetrics bool) (cpu, mem float64, hasUsed bool) {
	cpu, mem, hasUsed, _, _, _ = podLevelWith(p, usage, haveMetrics, nil, Ceiling{})
	return cpu, mem, hasUsed
}

// Ceiling is the most a container without a limit is counted as using: cores and GiB. Zero: none.
type Ceiling struct{ CPU, MemGiB float64 }

// podLevelWith is podLevel with the namespace's default requests (nil: off, the figure is exactly podLevel's); filled reports that a
// default was used for some container.
func podLevelWith(p *corev1.Pod, usage map[string]PodUsage, haveMetrics bool, d *RequestDefaults, ceiling Ceiling) (cpu, mem float64, hasUsed, filled bool, cutCPU, cutMem float64) {
	var reqCPU, reqMem float64
	if d != nil {
		reqCPU, reqMem, filled = effectiveRequests(p, *d)
	} else {
		for _, c := range p.Spec.Containers {
			reqCPU += c.Resources.Requests.Cpu().AsApproximateFloat64()
			reqMem += float64(c.Resources.Requests.Memory().Value()) / (1 << 30)
		}
	}
	cpu, mem = reqCPU, reqMem
	if !haveMetrics {
		return cpu, mem, false, filled, 0, 0
	}
	u, ok := usage[p.Namespace+"/"+p.Name]
	if !ok {
		return cpu, mem, false, filled, 0, 0
	}
	var usedCPU, usedMem float64
	for _, c := range p.Spec.Containers {
		// A container is counted as using at most its limit, or without one the platform's ceiling: the figure comes from the
		// child, and a wrong high one is the customer's bill.
		cpuMax, memMax := ceiling.CPU, ceiling.MemGiB
		if q, ok := c.Resources.Limits[corev1.ResourceCPU]; ok {
			cpuMax = q.AsApproximateFloat64()
		}
		if q, ok := c.Resources.Limits[corev1.ResourceMemory]; ok {
			memMax = q.AsApproximateFloat64() / (1 << 30)
		}
		cc, cm := u.CPU[c.Name], u.MemGiB[c.Name]
		if cpuMax > 0 && cc > cpuMax {
			cutCPU += cc - cpuMax
			cc = cpuMax
		}
		if memMax > 0 && cm > memMax {
			cutMem += cm - memMax
			cm = memMax
		}
		usedCPU += cc
		usedMem += cm
	}
	return max(reqCPU, usedCPU), max(reqMem, usedMem), true, filled, cutCPU, cutMem
}

func running(p *corev1.Pod) bool { return p.Status.Phase == corev1.PodRunning }

func podStart(p *corev1.Pod) time.Time {
	if p.Status.StartTime != nil {
		return p.Status.StartTime.UTC()
	}
	return time.Time{}
}

// classifySample turns one snapshot into the accumulator's inputs. The totals are computed over
// the raw listing, independently of the classification below (adapter-metered workloads are left
// out of both: their adapter is their bill).
func classifySample(rs *resolver, pods []corev1.Pod, pvcs []corev1.PersistentVolumeClaim, usage map[string]PodUsage, haveMetrics bool) ([]PodObs, []PVCObs) {
	var obs []PodObs
	mounts := map[string][]Bucket{} // ns/claim -> buckets of the pods that mount it
	skipMount := map[string]bool{}
	for i := range pods {
		p := &pods[i]
		b, skip := rs.bucket(p.Namespace, p.Labels)
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim == nil {
				continue
			}
			k := p.Namespace + "/" + v.PersistentVolumeClaim.ClaimName
			if skip {
				skipMount[k] = true
			} else {
				mounts[k] = append(mounts[k], b)
			}
		}
		if skip || !running(p) {
			continue
		}
		c, m, used, filled, cutCPU, cutMem := podLevelWith(p, usage, haveMetrics, rs.defaults, rs.ceiling)
		obs = append(obs, PodObs{Bucket: b, Start: podStart(p), CPU: c, MemGiB: m, HasUsed: used, Defaulted: filled, CutCPU: cutCPU, CutMemGiB: cutMem})
	}
	var po []PVCObs
	for i := range pvcs {
		c := &pvcs[i]
		if c.Status.Phase != corev1.ClaimBound {
			continue
		}
		q, ok := c.Status.Capacity[corev1.ResourceStorage]
		if !ok {
			continue
		}
		gib := float64(q.Value()) / (1 << 30)
		k := c.Namespace + "/" + c.Name
		var b Bucket
		if c.Labels[CompositionIDLabel] != "" || rs.platformNS[c.Namespace] {
			var skip bool
			if b, skip = rs.bucket(c.Namespace, c.Labels); skip {
				continue
			}
		} else if bs := mounts[k]; len(bs) > 0 {
			b = pickBucket(bs)
		} else if skipMount[k] {
			continue // mounted only by adapter-metered workloads
		} else {
			b = Bucket{Blueprint: BlueprintUnattributed}
		}
		class := "default"
		if c.Spec.StorageClassName != nil && *c.Spec.StorageClassName != "" {
			class = *c.Spec.StorageClassName
		}
		po = append(po, PVCObs{Bucket: b, Class: class, Start: c.CreationTimestamp.UTC(), GiB: gib})
	}
	return obs, po
}

// pickBucket is the deterministic bucket of a PVC mounted by pods of several buckets: the
// smallest composition id that has one, else the unattributed bucket.
func pickBucket(bs []Bucket) Bucket {
	sort.Slice(bs, func(i, j int) bool {
		a, b := bs[i], bs[j]
		if (a.CompositionID == "") != (b.CompositionID == "") {
			return a.CompositionID != ""
		}
		return a.CompositionID < b.CompositionID
	})
	return bs[0]
}

// UsageRecords turns a closed window into showback usage records (source as given, usually
// host-meter). Rows of the same bucket and metric are already unique.
func UsageRecords(c Closed, org, source, tenant string) []showback.UsageRecord {
	out := make([]showback.UsageRecord, 0, len(c.Rows))
	// The span of a piece that is not the whole window: a field of the record, never a tag (tags are the customer's).
	var ps, pe *time.Time
	if p := pieceStart(c); p.After(c.Start) {
		ps = &p
	}
	if !c.PieceEnd.IsZero() && c.PieceEnd.Before(c.End) {
		e := c.PieceEnd
		pe = &e
	}
	// The record id holds no blueprint version and no registry, so rows of one window that differ only in those fields are one record: the
	// quantities are summed, the version and registry are those of the version with the larger sum (the later version on a tie), and the id
	// is unchanged.
	type vpart struct {
		b Bucket
		q float64
	}
	at := map[string]int{}
	parts := map[string]map[string]*vpart{}
	winner := func(id string) Bucket {
		var best *vpart
		for _, v := range parts[id] {
			if best == nil || v.q > best.q || (v.q == best.q && (v.b.Version > best.b.Version || (v.b.Version == best.b.Version && v.b.Registry < best.b.Registry))) {
				best = v
			}
		}
		return best.b
	}
	for _, r := range c.Rows {
		res := r.Bucket.CompositionID
		if res == "" {
			res = r.Bucket.Scope
		}
		if res == "" {
			res = ResourceUnattributed
		}
		if r.Metric == MetricPVC {
			res += "/" + r.Class
		}
		id := showback.RecordIDForPiece(source, org, tenant, r.Bucket.Blueprint, res, r.Metric, c.Start, pieceStart(c), r.Bucket.CompositionID, "")
		if parts[id] == nil {
			parts[id] = map[string]*vpart{}
		}
		vk := r.Bucket.Version + "\x00" + r.Bucket.Registry
		if v := parts[id][vk]; v != nil {
			v.q += r.Quantity
		} else {
			parts[id][vk] = &vpart{b: r.Bucket, q: r.Quantity}
		}
		if i, ok := at[id]; ok {
			out[i].Quantity += r.Quantity
			out[i].Tags["basis"] = mergeBasis(out[i].Tags["basis"], r.Basis)
			setVersionTags(&out[i], winner(id))
			if r.Defaulted {
				out[i].Tags[TagDefaults] = TagDefaultsLimitRange
			}
			continue
		}
		// The tags of the order first: what the collector writes itself wins.
		tags := make(map[string]string, len(r.Tags)+5)
		maps.Copy(tags, r.Tags)
		tags["basis"] = r.Basis
		if r.Defaulted {
			tags[TagDefaults] = TagDefaultsLimitRange
		}
		if r.Bucket.CompositionID != "" {
			tags["composition_id"] = r.Bucket.CompositionID
		}
		if r.Metric == MetricPVC {
			tags["storage_class"] = r.Class
		}
		rec := showback.UsageRecord{
			RecordID: id,
			Org:      org, Tenant: tenant, Blueprint: r.Bucket.Blueprint, ResourceID: res,
			Metric: r.Metric, Quantity: r.Quantity, Unit: r.Unit, WindowStart: c.Start, WindowEnd: c.End,
			Tags: tags, Source: source,
			CompositionID: r.Bucket.CompositionID,
			PieceStart:    ps, PieceEnd: pe,
		}
		setVersionTags(&rec, r.Bucket)
		at[id] = len(out)
		out = append(out, rec)
	}
	return out
}

// setVersionTags sets the blueprint version and the registry mark of a record from a bucket (and clears what the bucket does not have).
func setVersionTags(u *showback.UsageRecord, b Bucket) {
	u.BlueprintVersion = b.Version
	delete(u.Tags, "blueprint_version")
	delete(u.Tags, "registry")
	if b.Version != "" {
		u.Tags["blueprint_version"] = b.Version
	}
	if b.Registry != "" {
		u.Tags["registry"] = b.Registry
	}
}

// StampTenure sets the Lease tenure of the holder on every record (nil: no Lease, or its tenure could not be read: records stay as they
// were and are rated without a fence).
func StampTenure(recs []showback.UsageRecord, t *showback.Tenure) {
	if t == nil {
		return
	}
	for i := range recs {
		e, at := t.Epoch, t.LeaseAt
		recs[i].PieceEpoch, recs[i].PieceLease, recs[i].PieceLeaseAt = &e, t.Lease, &at
	}
}

// pieceStart is where the piece of the closed window starts (its window's start when unknown).
func pieceStart(c Closed) time.Time {
	if c.PieceStart.IsZero() || c.PieceStart.Before(c.Start) {
		return c.Start
	}
	return c.PieceStart
}

// ObservedRows are the unclassified compute totals of a closed window.
func ObservedRows(c Closed, tenant string) []showback.ObservedRow {
	units := map[string]string{MetricCPU: UnitCore, MetricMemory: UnitGiB, MetricPVC: UnitGiB}
	var out []showback.ObservedRow
	var piece *time.Time
	if p := pieceStart(c); p.After(c.Start) {
		piece = &p
	}
	for _, m := range []string{MetricCPU, MetricMemory, MetricPVC} {
		out = append(out, showback.ObservedRow{Feed: showback.FeedCompute, Tenant: tenant, Metric: m,
			WindowStart: c.Start, WindowEnd: c.End, Quantity: c.Observed[m], Unit: units[m], PieceStart: piece})
	}
	return out
}

// versionOf is the version part of an apiVersion ("group/version").
func versionOf(apiVersion string) string {
	if i := strings.LastIndex(apiVersion, "/"); i >= 0 {
		return apiVersion[i+1:]
	}
	return apiVersion
}

// mergeBasis is the basis of a record summed from two rows. "requests" says use is not billed and stays; otherwise rows that differ were
// billed by use with figures for a part only.
func mergeBasis(a, b string) string {
	switch {
	case a == b:
		return a
	case a == BasisRequests || b == BasisRequests:
		return BasisRequests
	}
	return BasisSome
}
