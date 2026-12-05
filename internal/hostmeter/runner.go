package hostmeter

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// Usage is one container's metrics.k8s.io sample.
type Usage struct{ CPUCores, MemBytes float64 }

// Cluster is what the meter reads from the host cluster. Read-only by construction.
type Cluster interface {
	// TenantNamespaces maps each namespace carrying krateo.io/tenant-user to that value.
	TenantNamespaces(ctx context.Context) (map[string]string, error)
	Pods(ctx context.Context, namespaces []string) ([]corev1.Pod, error)
	PVCs(ctx context.Context, namespaces []string) ([]corev1.PersistentVolumeClaim, error)
	// PodMetrics returns usage by "<namespace>/<pod>" then container name.
	PodMetrics(ctx context.Context, namespaces []string) (map[string]map[string]Usage, error)
	Index(ctx context.Context) (*blueprintindex.Index, error)
}

// Sink is where records go (showback.Client).
type Sink interface {
	Post(ctx context.Context, records []showback.UsageRecord) error
}

type bucketKey struct{ tenant, ns, blueprint string }
type pvcKey struct {
	bucketKey
	class string
}

// windowAcc accumulates the sampled series of one window.
type windowAcc struct {
	usageTicks int
	cpu, mem   map[bucketKey]float64 // sum over ticks of the bucket's usage
	pvcTicks   int
	pvc        map[pvcKey]float64 // sum over ticks of bound capacity, GiB
}

func newAcc() *windowAcc {
	return &windowAcc{cpu: map[bucketKey]float64{}, mem: map[bucketKey]float64{}, pvc: map[pvcKey]float64{}}
}

// Runner is the meter loop.
type Runner struct {
	Cfg     Config
	Cluster Cluster
	Sink    Sink
	Log     logr.Logger
	Metrics *Metrics
	// Now is the clock (tests).
	Now func() time.Time

	snaps    map[types.UID]*podSnap
	wins     map[time.Time]*windowAcc
	next     time.Time // oldest window not yet written
	lastOK   time.Time // the last successful sample
	indexVer string
}

func (r *Runner) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

// Start runs until ctx ends, ticking every tick.
func (r *Runner) Start(ctx context.Context, tick time.Duration) error {
	t := time.NewTicker(tick)
	defer t.Stop()
	for {
		r.Tick(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Tick samples the host once and closes every window that is due.
func (r *Runner) Tick(ctx context.Context) {
	now := r.now()
	if r.snaps == nil {
		r.snaps, r.wins = map[types.UID]*podSnap{}, map[time.Time]*windowAcc{}
	}
	if r.next.IsZero() {
		// No backfill: the first window is the one now running (its early samples are lost, so
		// its usage can only be understated, and requests still cover it).
		r.next, _ = Window(now, r.Cfg.Interval)
	}
	if err := r.sample(ctx, now); err != nil {
		r.Log.Error(err, "host sample failed; nothing is written for a window that cannot be read")
	} else {
		r.lastOK = now
	}
	r.closeDue(ctx, now)
}

func (r *Runner) fail(what string, err error) error {
	r.Metrics.sampleFail.WithLabelValues(what).Inc()
	return fmt.Errorf("%s: %w", what, err)
}

// sample reads the host once and folds it into the pod snapshots and the current window.
func (r *Runner) sample(ctx context.Context, now time.Time) error {
	tenants, err := r.Cluster.TenantNamespaces(ctx)
	if err != nil {
		return r.fail("namespaces", err)
	}
	var nss []string
	for ns := range tenants {
		nss = append(nss, ns)
	}
	sort.Strings(nss)
	ix, err := r.Cluster.Index(ctx)
	if err != nil {
		return r.fail("index", err)
	}
	pods, err := r.Cluster.Pods(ctx, nss)
	if err != nil {
		return r.fail("pods", err)
	}
	pvcs, err := r.Cluster.PVCs(ctx, nss)
	if err != nil {
		return r.fail("pvcs", err)
	}
	usage, uerr := r.Cluster.PodMetrics(ctx, nss)
	if uerr != nil {
		// Not fatal: requests still bill. The window then has fewer usage ticks.
		r.Metrics.sampleFail.WithLabelValues("metrics").Inc()
		r.Log.Info("metrics.k8s.io unavailable this tick; billing on requests", "err", uerr.Error())
	}
	r.indexVer = ix.Version

	ws, _ := Window(now, r.Cfg.Interval)
	acc := r.wins[ws]
	if acc == nil {
		acc = newAcc()
		r.wins[ws] = acc
	}

	seen := map[types.UID]bool{}
	podBuckets := map[string][]string{} // ns/pod -> blueprints of its metered containers
	for i := range pods {
		p := &pods[i]
		tenant, ok := tenants[p.Namespace]
		if !ok || tenant == "" {
			continue
		}
		snap, verdicts := r.snapshotPod(p, tenant, ix, now)
		seen[p.UID] = true
		r.snaps[p.UID] = snap
		for _, c := range snap.ctrs {
			podBuckets[p.Namespace+"/"+p.Name] = append(podBuckets[p.Namespace+"/"+p.Name], c.blueprint)
		}
		if uerr == nil {
			for cname, u := range usage[p.Namespace+"/"+p.Name] {
				v, ok := verdicts[cname]
				if !ok || v.skip {
					continue
				}
				k := bucketKey{tenant, p.Namespace, v.blueprint}
				acc.cpu[k] += u.CPUCores
				acc.mem[k] += u.MemBytes
			}
		}
	}
	if uerr == nil {
		acc.usageTicks++
	}
	// A pod that vanished keeps its snapshot, closed at the last time it was seen.
	for uid, s := range r.snaps {
		if seen[uid] || s.gone {
			continue
		}
		s.gone = true
		for i := range s.ctrs {
			if s.ctrs[i].end.IsZero() {
				s.ctrs[i].end = s.lastSeen
			}
		}
	}

	// PVC capacity, attributed to the blueprint of the pods that mount it.
	mounts := map[string][]string{} // ns/claim -> blueprints
	skippedMounts := map[string]bool{}
	for i := range pods {
		p := &pods[i]
		key := p.Namespace + "/" + p.Name
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim == nil {
				continue
			}
			ck := p.Namespace + "/" + v.PersistentVolumeClaim.ClaimName
			if bps := podBuckets[key]; len(bps) > 0 {
				mounts[ck] = append(mounts[ck], bps...)
			} else if _, synced := p.Labels[ManagedByLabel]; !synced {
				mounts[ck] = append(mounts[ck], BlueprintPlatform)
			} else {
				skippedMounts[ck] = true
			}
		}
	}
	for i := range pvcs {
		c := &pvcs[i]
		if c.Status.Phase != corev1.ClaimBound {
			continue
		}
		q, ok := c.Status.Capacity[corev1.ResourceStorage]
		if !ok {
			continue
		}
		ck := c.Namespace + "/" + c.Name
		bp := pickBlueprint(mounts[ck])
		if bp == "" {
			if skippedMounts[ck] {
				continue // mounted only by adapter-metered workloads
			}
			bp = BlueprintUnattributed
		}
		class := "default"
		if c.Spec.StorageClassName != nil && *c.Spec.StorageClassName != "" {
			class = *c.Spec.StorageClassName
		}
		acc.pvc[pvcKey{bucketKey{tenants[c.Namespace], c.Namespace, bp}, class}] += float64(q.Value()) / (1 << 30)
	}
	acc.pvcTicks++
	return nil
}

// pickBlueprint is the deterministic bucket of a PVC mounted by pods of several: the smallest
// real blueprint, else _unattributed, else _platform.
func pickBlueprint(bps []string) string {
	best, rank := "", 0
	for _, b := range bps {
		rk := 3
		switch b {
		case BlueprintUnattributed:
			rk = 2
		case BlueprintPlatform:
			rk = 1
		}
		if rk > rank || (rk == rank && rk == 3 && b < best) {
			best, rank = b, rk
		}
	}
	return best
}

// closeDue writes every window whose end plus grace has passed.
func (r *Runner) closeDue(ctx context.Context, now time.Time) {
	for ws := r.next; !ws.Add(r.Cfg.Interval).Add(r.Cfg.Grace).After(now); ws = r.next {
		we := ws.Add(r.Cfg.Interval)
		if r.lastOK.Before(we) {
			// No successful sample since the window ended: its last statuses are unknown.
			if now.After(we.Add(r.Cfg.MaxLate)) {
				r.Metrics.gaps.Inc()
				r.Log.Error(errors.New("host unreadable"), "window not written, never zero-filled", "windowStart", ws)
				r.advance(ws)
				continue
			}
			return
		}
		recs := r.records(ws, we)
		if r.Cfg.DryRun {
			r.Log.Info("dry-run window", "windowStart", ws, "records", len(recs))
		} else if err := r.post(ctx, recs); err != nil {
			var perm *showback.PermanentError
			if errors.As(err, &perm) {
				r.Metrics.postFail.WithLabelValues("permanent").Inc()
				r.Log.Error(err, "showback refused the window; not retried", "windowStart", ws)
				r.advance(ws)
				continue
			}
			r.Metrics.postFail.WithLabelValues("transient").Inc()
			r.Log.Error(err, "post failed; retried next tick", "windowStart", ws)
			return
		}
		r.Metrics.windows.Inc()
		r.Metrics.records.Add(float64(len(recs)))
		r.advance(ws)
	}
}

func (r *Runner) advance(ws time.Time) {
	r.next = ws.Add(r.Cfg.Interval)
	delete(r.wins, ws)
	for uid, s := range r.snaps {
		if !s.gone {
			continue
		}
		keep := false
		for _, c := range s.ctrs {
			if c.end.After(r.next) {
				keep = true
			}
		}
		if !keep {
			delete(r.snaps, uid)
		}
	}
}

func (r *Runner) post(ctx context.Context, recs []showback.UsageRecord) error {
	const batch = 500
	for len(recs) > 0 {
		n := min(batch, len(recs))
		if err := r.Sink.Post(ctx, recs[:n]); err != nil {
			return err
		}
		recs = recs[n:]
	}
	return nil
}

type quantities struct {
	cpuReq, memReqBytes float64 // average over the window
	active              []interval
}

// records computes the window's usage records. quantity = max(requests x time running in the
// window, mean of the metrics.k8s.io samples); blueprint.active is the hours at least one
// matched container of a real blueprint ran.
func (r *Runner) records(ws, we time.Time) []showback.UsageRecord {
	win := we.Sub(ws).Seconds()
	acc := r.wins[ws]
	if acc == nil {
		acc = newAcc()
	}
	req := map[bucketKey]*quantities{}
	for _, s := range r.snaps {
		for _, c := range s.ctrs {
			sec := overlap(c.start, c.end, ws, we)
			if sec <= 0 {
				continue
			}
			k := bucketKey{s.tenant, s.ns, c.blueprint}
			q := req[k]
			if q == nil {
				q = &quantities{}
				req[k] = q
			}
			q.cpuReq += c.cpuReq * sec / win
			q.memReqBytes += c.memReq * sec / win
			if c.blueprint != BlueprintUnattributed && c.blueprint != BlueprintPlatform {
				q.active = append(q.active, interval{c.start, c.end})
			}
		}
	}
	keys := map[bucketKey]bool{}
	for k := range req {
		keys[k] = true
	}
	for k := range acc.cpu {
		keys[k] = true
	}
	var out []showback.UsageRecord
	emit := func(k bucketKey, resource, metric, unit string, qty float64, tags map[string]string) {
		if !r.Cfg.Metrics[metric] {
			return
		}
		tags["index_version"] = r.indexVer
		tags["namespace"] = k.ns
		out = append(out, showback.UsageRecord{
			RecordID: showback.RecordID(r.Cfg.Org, k.tenant, k.blueprint, resource, metric, ws),
			Org:      r.Cfg.Org, Tenant: k.tenant, Blueprint: k.blueprint, ResourceID: resource,
			Metric: metric, Quantity: qty, Unit: unit, WindowStart: ws, WindowEnd: we,
			Tags: tags, Source: r.Cfg.Source,
		})
	}
	for k := range keys {
		res := k.ns + "/" + k.blueprint
		q := req[k]
		if q == nil {
			q = &quantities{}
		}
		var usedCPU, usedMem float64
		if acc.usageTicks > 0 {
			usedCPU, usedMem = acc.cpu[k]/float64(acc.usageTicks), acc.mem[k]/float64(acc.usageTicks)
		}
		cpu, basis := max2(q.cpuReq, usedCPU)
		emit(k, res, MetricCPU, UnitCore, cpu, map[string]string{"basis": basis})
		memReq := q.memReqBytes / (1 << 30)
		mem, basis := max2(memReq, usedMem/(1<<30))
		emit(k, res, MetricMemory, UnitGiB, mem, map[string]string{"basis": basis})
		if hrs := unionSeconds(q.active, ws, we) / 3600; hrs > 0 {
			emit(k, res, MetricActive, UnitInstanceHour, hrs, map[string]string{})
		}
	}
	if acc.pvcTicks > 0 {
		for k, sum := range acc.pvc {
			emit(k.bucketKey, k.ns+"/"+k.blueprint+"/"+k.class, MetricPVC, UnitGiB, sum/float64(acc.pvcTicks), map[string]string{"storage_class": k.class})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].ResourceID != out[j].ResourceID {
			return out[i].ResourceID < out[j].ResourceID
		}
		return out[i].Metric < out[j].Metric
	})
	return out
}

func max2(req, used float64) (float64, string) {
	if used > req {
		return used, "usage"
	}
	return req, "requests"
}
