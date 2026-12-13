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

// ContainerStat is one container's kubelet stats (/stats/summary): the cumulative CPU counter
// and the memory working set, with the container's start time.
type ContainerStat struct {
	Start    time.Time
	CPUNanos uint64
	MemBytes float64
}

// Cluster is what the meter reads from the host cluster. Read-only by construction.
type Cluster interface {
	// TenantNamespaces maps each namespace carrying krateo.io/tenant-user to that value.
	TenantNamespaces(ctx context.Context) (map[string]string, error)
	// SandboxRuns maps each sandbox run namespace that has a tenant annotation to what the
	// platform stamped on it.
	SandboxRuns(ctx context.Context) (map[string]SandboxRun, error)
	// Records reads the blueprint records (approved.digest, approved.metering), uncached.
	Records(ctx context.Context) (map[string]blueprintindex.Record, error)
	Pods(ctx context.Context, namespaces []string) ([]corev1.Pod, error)
	PVCs(ctx context.Context, namespaces []string) ([]corev1.PersistentVolumeClaim, error)
	// Summary returns the kubelets' container stats by "<namespace>/<pod>" then container name. A
	// non-nil error with a non-nil map is a partial answer (some node unreadable).
	Summary(ctx context.Context) (map[string]map[string]ContainerStat, error)
	Index(ctx context.Context) (*blueprintindex.Index, error)
	// Grants reads the blueprint rollout record (which blueprints each tenant holds).
	Grants(ctx context.Context) (*Grants, error)
	// TenantClaims reads the tenant-scoped image claims (see blueprintindex.ClaimSet). They are
	// consulted only for a digest the global index does not know.
	TenantClaims(ctx context.Context) (*blueprintindex.ClaimSet, error)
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

// windowAcc accumulates one window: CPU seconds from counter deltas, and the sampled gauges.
type windowAcc struct {
	cpuSeconds map[bucketKey]float64 // CPU time used inside the window (counter deltas)
	memTicks   int
	mem        map[bucketKey]float64 // sum over ticks of the working set, bytes
	pvcTicks   int
	pvc        map[pvcKey]float64 // sum over ticks of bound capacity, GiB
}

func newAcc() *windowAcc {
	return &windowAcc{cpuSeconds: map[bucketKey]float64{}, mem: map[bucketKey]float64{}, pvc: map[pvcKey]float64{}}
}

// ctrCounter is the last reading of one container's cumulative CPU counter.
type ctrCounter struct {
	start time.Time
	nanos uint64
	at    time.Time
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
	counters map[string]*ctrCounter // podUID/container
	wins     map[time.Time]*windowAcc
	next     time.Time // oldest window not yet written
	lastOK   time.Time // the last successful sample
	indexVer string
	// claims is the tenant claim set read this tick, consulted by classify.
	claims *blueprintindex.ClaimSet
	// sbxRefused is the (namespace, reason) pairs already counted and logged.
	sbxRefused map[string]struct{}
	// platform is the last computed window's _platform usage per tenant (see footprint.go).
	platform map[string]platformUse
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
		r.snaps, r.wins, r.counters = map[types.UID]*podSnap{}, map[time.Time]*windowAcc{}, map[string]*ctrCounter{}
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
	// Sandbox run namespaces are metered under the tenant the platform stamped on them. A
	// namespace that is also a tenant namespace stays a tenant namespace.
	runs, err := r.Cluster.SandboxRuns(ctx)
	if err != nil {
		return r.fail("sandbox namespaces", err)
	}
	for ns := range tenants {
		delete(runs, ns)
	}
	var records map[string]blueprintindex.Record
	if len(runs) > 0 {
		if records, err = r.Cluster.Records(ctx); err != nil {
			return r.fail("records", err)
		}
	}
	sbx := r.resolveSandboxes(runs, records)
	all := make(map[string]string, len(tenants)+len(runs))
	for ns, t := range tenants {
		all[ns] = t
	}
	for ns, run := range runs {
		all[ns] = run.Tenant
	}
	tenants = all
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
	gr, err := r.Cluster.Grants(ctx)
	if err != nil {
		return r.fail("rollout", err)
	}
	claims, err := r.Cluster.TenantClaims(ctx)
	if err != nil {
		return r.fail("tenant claims", err)
	}
	r.claims = claims
	stats, serr := r.Cluster.Summary(ctx)
	if serr != nil {
		// Not fatal: requests still bill, and a missed tick loses no CPU (the counter's next
		// delta covers the gap). Memory is not sampled on a partial tick.
		r.Metrics.sampleFail.WithLabelValues("stats").Inc()
		r.Log.Info("kubelet stats unavailable (in part) this tick; billing on requests where missing", "err", serr.Error())
	}
	r.indexVer = ix.Version
	if claims != nil && claims.Version != "" {
		r.indexVer += "+" + claims.Version
	}

	ws, _ := Window(now, r.Cfg.Interval)
	acc := r.wins[ws]
	if acc == nil {
		acc = newAcc()
		r.wins[ws] = acc
	}

	seen := map[types.UID]bool{}
	seenCtr := map[string]bool{}
	podBuckets := map[string][]string{}           // ns/pod -> blueprints of its metered containers
	unindexed := map[string]map[string]struct{}{} // tenant -> digests the index holds nothing for
	for i := range pods {
		p := &pods[i]
		tenant, ok := tenants[p.Namespace]
		if !ok || tenant == "" {
			continue
		}
		snap, verdicts := r.snapshotPod(p, tenant, ix, gr, sbx, now)
		seen[p.UID] = true
		r.snaps[p.UID] = snap
		for _, v := range verdicts {
			if v.digest == "" {
				continue
			}
			if unindexed[tenant] == nil {
				unindexed[tenant] = map[string]struct{}{}
			}
			unindexed[tenant][v.digest] = struct{}{}
		}
		for _, c := range snap.ctrs {
			podBuckets[p.Namespace+"/"+p.Name] = append(podBuckets[p.Namespace+"/"+p.Name], c.blueprint)
		}
		for cname, st := range stats[p.Namespace+"/"+p.Name] {
			v, ok := verdicts[cname]
			if !ok || v.skip {
				continue
			}
			k := bucketKey{tenant, p.Namespace, v.blueprint}
			r.addCounter(string(p.UID)+"/"+cname, k, st, now)
			if serr == nil {
				acc.mem[k] += st.MemBytes
			}
			seenCtr[string(p.UID)+"/"+cname] = true
		}
	}
	r.Metrics.setUnindexed(unindexed)
	if serr == nil {
		acc.memTicks++
	}
	for key := range r.counters {
		if !seenCtr[key] {
			delete(r.counters, key)
		}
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
		if sv, isRun := sbx[c.Namespace]; isRun {
			// The usage of a run namespace goes where the namespace goes.
			if sv.skip {
				continue
			}
			bp = sv.blueprint
		}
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
		r.checkFootprint(ws)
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
// window, CPU seconds used in the window / window); blueprint.active is 1 when at least one
// matched container of a real blueprint ran in the window.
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
	for k := range acc.cpuSeconds {
		keys[k] = true
	}
	r.platform = map[string]platformUse{}
	var out []showback.UsageRecord
	emit := func(k bucketKey, resource, metric, unit string, qty float64, tags map[string]string) {
		if !r.Cfg.Metrics[metric] {
			return
		}
		tags["index_version"] = r.indexVer
		tags["namespace"] = k.ns
		out = append(out, showback.UsageRecord{
			RecordID: showback.RecordID(r.Cfg.Source, r.Cfg.Org, k.tenant, k.blueprint, resource, metric, ws),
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
		// used CPU is an average core level: CPU seconds of the counter's deltas over the window.
		usedCPU := acc.cpuSeconds[k] / win
		var usedMem float64
		if acc.memTicks > 0 {
			usedMem = acc.mem[k] / float64(acc.memTicks)
		}
		cpu, basis := max2(q.cpuReq, usedCPU)
		if k.blueprint == BlueprintPlatform {
			u := r.platform[k.tenant]
			u.cpu += cpu
			u.memGiB += max(q.memReqBytes/(1<<30), usedMem/(1<<30))
			r.platform[k.tenant] = u
		}
		emit(k, res, MetricCPU, UnitCore, cpu, map[string]string{"basis": basis})
		memReq := q.memReqBytes / (1 << 30)
		mem, basis := max2(memReq, usedMem/(1<<30))
		emit(k, res, MetricMemory, UnitGiB, mem, map[string]string{"basis": basis})
		// A level, like every metric: 1 instance held over the window when at least one matched
		// container of the blueprint ran in it. The hourly fee is converted in the price list.
		if unionSeconds(q.active, ws, we) > 0 {
			emit(k, res, MetricActive, UnitInstance, 1, map[string]string{})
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

// addCounter folds one container's cumulative CPU counter into the windows. The delta since the
// previous reading is spread over the windows the interval covers. A container first seen
// mid-life is baselined at its counter (the earlier use belongs to no window of ours), but one
// that started inside a still-open window counts from 0, so a meter restart loses nothing it can
// still recover. A different start time or a counter that went down is a new instance, from 0.
func (r *Runner) addCounter(key string, k bucketKey, st ContainerStat, now time.Time) {
	prev := r.counters[key]
	r.counters[key] = &ctrCounter{start: st.Start, nanos: st.CPUNanos, at: now}
	var from time.Time
	var nanos uint64
	switch {
	case prev == nil:
		if st.Start.IsZero() || st.Start.Before(r.next) {
			return
		}
		from, nanos = st.Start, st.CPUNanos
	case !prev.start.Equal(st.Start) || st.CPUNanos < prev.nanos:
		from, nanos = st.Start, st.CPUNanos
	default:
		from, nanos = prev.at, st.CPUNanos-prev.nanos
	}
	if !now.After(from) || nanos == 0 {
		return
	}
	secs := float64(nanos) / 1e9
	total := now.Sub(from).Seconds()
	for ws, _ := Window(from, r.Cfg.Interval); ws.Before(now); ws = ws.Add(r.Cfg.Interval) {
		if ws.Before(r.next) {
			continue
		}
		ov := overlap(from, now, ws, ws.Add(r.Cfg.Interval))
		if ov <= 0 {
			continue
		}
		acc := r.wins[ws]
		if acc == nil {
			acc = newAcc()
			r.wins[ws] = acc
		}
		acc.cpuSeconds[k] += secs * ov / total
	}
}
