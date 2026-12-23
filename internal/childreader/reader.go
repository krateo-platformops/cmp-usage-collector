// Package childreader is the collector's child reader: one loop that reads each tenant child
// through the read-only credential the tenant's SelfserviceKrateo publishes (status.childAccess),
// and turns what it reads into
//
//   - compute rows (source host-meter): per 5-minute window and composition, the CPU, memory and
//     PVC capacity, max(requested, used) when the child serves pod metrics, else requested;
//   - resource ledger revisions (source ledger-reader), driven by MeterDefinition resources:
//     poll-and-diff against showback's open rows, no local state;
//   - observed totals (the unattributed contract's denominators) and heartbeats.
//
// Nothing the child says decides the tenant (the namespace label of the parent composition does),
// the reader holds no state it cannot rebuild from showback and the child, and a snapshot that
// could not be completed produces a failure heartbeat, never a zero.
package childreader

import (
	"context"
	crand "crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// Config configures the reader.
type Config struct {
	Org string
	// TagKeys are the labels of a composition whose values are copied onto its usage rows as tags (tags.go); empty: no tag is added.
	TagKeys []string
	// TagResources also sends those tags on the ledger revisions of external resources and compositions (showback derives their usage
	// rows from them). Off by default: it needs a showback that announces resourceTags (a process that is configured with it waits for it).
	TagResources bool
	// Source is the compute rows' source (host-meter).
	Source string
	// Poll is the period of one child's snapshot; Jitter is added (0..Jitter) to each.
	Poll, Jitter time.Duration
	// Tick is how often the scheduler looks for children that are due.
	Tick time.Duration
	// Refresh is how often the children, meter definitions and blueprint records are re-read.
	Refresh time.Duration
	// Concurrency caps the snapshots running at once.
	Concurrency int
	// Window is the compute window; Grace and MaxLate close it (see Accumulator.Take).
	Window, Grace, MaxLate time.Duration
	// SampleWindow is the period of the one-minute utilization samples (a monitoring series posted to POST /v1/samples, never rated);
	// 0 turns them off. It is independent of Window, which is the billing window.
	SampleWindow time.Duration
	// PlatformNamespaces are the child namespaces whose pods are the child composition itself
	// (the child's own platform), and PlatformBlueprint the blueprint they are attributed to.
	// PlatformNamespace is the legacy single namespace: when set it is added to the list. When
	// both are empty, DefaultPlatformNamespaces apply.
	PlatformNamespaces []string
	PlatformNamespace  string
	PlatformBlueprint  string
	// DryRun computes and logs, posts nothing.
	DryRun bool
	// Since is the instant this process became the sampler (it acquired the lease): nothing before it is this process's to account
	// for. Zero: no bound (one process, no lease).
	Since time.Time
	// Tenure is this process's tenure of the Lease (which Lease, when it was created, and its leaseTransitions when this process acquired
	// it): every usage record it posts carries it, so showback rates a piece only for the part no newer holder's piece of the same
	// Lease covers. nil: no Lease, or the tenure could not be read.
	Tenure *showback.Tenure
}

// Defaults fills the zero values.
func (c Config) Defaults() Config {
	if c.Source == "" {
		c.Source = "host-meter"
	}
	if c.Poll <= 0 {
		c.Poll = time.Minute
	}
	if c.Jitter < 0 {
		c.Jitter = 0
	}
	if c.Tick <= 0 {
		c.Tick = 5 * time.Second
	}
	if c.Refresh <= 0 {
		c.Refresh = time.Minute
	}
	if c.Concurrency <= 0 {
		c.Concurrency = 4
	}
	if c.Window <= 0 {
		c.Window = 5 * time.Minute
	}
	if c.Grace < 0 {
		c.Grace = 0
	}
	if c.MaxLate <= 0 {
		c.MaxLate = 10 * time.Minute
	}
	c.PlatformNamespaces = PlatformSet(c.PlatformNamespaces, c.PlatformNamespace)
	c.PlatformNamespace = ""
	if c.PlatformBlueprint == "" {
		c.PlatformBlueprint = "selfservice-krateo"
	}
	return c
}

// DefaultPlatformNamespaces are the child namespaces attributed to the parent composition when
// none is configured: the child platform's own namespaces.
var DefaultPlatformNamespaces = []string{"krateo-system", "kyverno", "kube-system"}

// PlatformSet is the effective list of platform namespaces: list plus the legacy single
// namespace (added when set, de-duplicated, order kept); DefaultPlatformNamespaces when both are empty.
func PlatformSet(list []string, single string) []string {
	seen := map[string]bool{}
	var out []string
	for _, n := range append(append([]string{}, list...), single) {
		if n = strings.TrimSpace(n); n != "" && !seen[n] {
			seen[n] = true
			out = append(out, n)
		}
	}
	if len(out) == 0 {
		return append([]string{}, DefaultPlatformNamespaces...)
	}
	return out
}

func nsSet(l []string) map[string]bool {
	m := make(map[string]bool, len(l))
	for _, n := range l {
		m[n] = true
	}
	return m
}

// Sink is where everything goes (showback.Client).
type Sink interface {
	Post(ctx context.Context, records []showback.UsageRecord) error
	PostResources(ctx context.Context, revs []showback.ResourceRevision) error
	PostObserved(ctx context.Context, rows []showback.ObservedRow) error
	PostSamples(ctx context.Context, rows []showback.SampleRow) error
	PostHeartbeat(ctx context.Context, hb showback.Heartbeat) error
	PostRoster(ctx context.Context, ro showback.Roster) error
	OpenResources(ctx context.Context, tenant string) ([]showback.ResourceRevision, error)
}

// Reader is the child reader.
type Reader struct {
	Cfg     Config
	Parent  Parent
	Open    Opener
	Sink    Sink
	Log     logr.Logger
	Metrics *Metrics
	// Now and Rand are the clock and the jitter source (tests).
	Now  func() time.Time
	Rand func() float64

	mu          sync.Mutex
	states      map[types.UID]*childState
	defs        []MeterDefinition
	kinds       map[string]KindEntry
	lastRefresh time.Time
	closing     map[string]struct{} // tenants whose rows must be ended (their child is gone)
	status      map[string]meterStatus
	sem         chan struct{}
	wg          sync.WaitGroup
}

type childState struct {
	mu       sync.Mutex
	child    Child
	nextPoll time.Time
	running  bool

	api      ChildAPI
	credHash [sha256.Size]byte
	metrics  bool // pod metrics served (probed when the credential changes)

	acc     *Accumulator
	pending []Closed
	// tagSnaps are the composition tags the recent polls read (tags.go); empty when no tag key is configured.
	tagSnaps []tagSnap

	// The one-minute sample accumulator and its closed minutes, nil/empty when SampleWindow is 0.
	sacc     *Accumulator
	spending []Closed

	// polled: a snapshot was attempted. kindObjs: objects listed per kind (KindKey) in the last
	// poll, nil when that poll failed (the kinds could not be listed).
	polled   bool
	kindObjs map[string]int
}

func (r *Reader) now() time.Time {
	if r.Now != nil {
		return r.Now().UTC()
	}
	return time.Now().UTC()
}

func (r *Reader) jitter() time.Duration {
	if r.Cfg.Jitter <= 0 {
		return 0
	}
	f := unit()
	if r.Rand != nil {
		f = r.Rand()
	}
	return time.Duration(f * float64(r.Cfg.Jitter))
}

// Run steps until ctx ends.
func (r *Reader) Run(ctx context.Context) {
	t := time.NewTicker(r.Cfg.Defaults().Tick)
	defer t.Stop()
	for {
		r.Step(ctx)
		select {
		case <-ctx.Done():
			r.Wait()
			r.FlushAll(context.WithoutCancel(ctx))
			return
		case <-t.C:
		}
	}
}

// FlushTimeout bounds the final post of Run; the chart's terminationGracePeriodSeconds must
// cover it.
const FlushTimeout = 20 * time.Second

// FlushAll posts every window of every child that holds a sample, the open one included, so a
// restart never takes a measured window with it. A window is posted under a deterministic id, so
// a successor that posts the same window later replaces it. Nothing is retried: this is the end
// of the process.
func (r *Reader) FlushAll(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, FlushTimeout)
	defer cancel()
	r.mu.Lock()
	all := make([]*childState, 0, len(r.states))
	for _, st := range r.states {
		all = append(all, st)
	}
	r.mu.Unlock()
	for _, st := range all {
		st.mu.Lock()
		tenant := st.child.Tenant
		if st.acc != nil {
			drained := st.acc.Drain()
			st.stampTags(drained)
			st.pending = append(st.pending, drained...)
		}
		if st.sacc != nil {
			st.spending = append(st.spending, st.sacc.Drain()...)
		}
		st.mu.Unlock()
		r.flush(ctx, st, tenant, r.now())
		r.flushSamples(ctx, st, tenant, r.now())
	}
}

// Wait blocks until the snapshots launched so far are done.
func (r *Reader) Wait() { r.wg.Wait() }

// Step refreshes what is due and launches a snapshot of every child that is due, within the
// concurrency cap. It does not wait for them (see Wait).
func (r *Reader) Step(ctx context.Context) {
	now := r.now()
	r.mu.Lock()
	if r.sem == nil {
		r.Cfg = r.Cfg.Defaults()
		if r.Metrics == nil {
			r.Metrics = NewMetrics(nil)
		}
		r.sem = make(chan struct{}, r.Cfg.Concurrency)
		r.states = map[types.UID]*childState{}
		r.closing = map[string]struct{}{}
		r.status = map[string]meterStatus{}
	}
	due := r.lastRefresh.IsZero() || now.Sub(r.lastRefresh) >= r.Cfg.Refresh
	r.mu.Unlock()
	if due {
		r.refresh(ctx)
	}
	r.writeMeterStatus(ctx, now)
	r.mu.Lock()
	var run []*childState
	for _, st := range r.states {
		st.mu.Lock()
		if !st.running && !st.nextPoll.After(now) && st.child.Access != nil {
			run = append(run, st)
		}
		st.mu.Unlock()
	}
	r.mu.Unlock()
	sort.Slice(run, func(i, j int) bool { return run[i].child.UID < run[j].child.UID })
	for _, st := range run {
		select {
		case r.sem <- struct{}{}:
		default:
			continue // at the cap: it stays due, and is picked up on a later tick
		}
		st.mu.Lock()
		st.running = true
		st.nextPoll = now.Add(r.Cfg.Poll + r.jitter())
		st.mu.Unlock()
		r.wg.Add(1)
		go func() {
			defer r.wg.Done()
			defer func() { <-r.sem }()
			r.poll(ctx, st)
			st.mu.Lock()
			st.running = false
			st.mu.Unlock()
		}()
	}
}

// refresh re-reads the children, the meter definitions and the blueprint records. A failed read
// keeps what was known: a parent API blip never makes a child disappear.
func (r *Reader) refresh(ctx context.Context) {
	now := r.now()
	children, err := r.Parent.Children(ctx)
	if err != nil {
		r.Log.Error(err, "cannot list the child compositions; keeping the known children")
		r.Metrics.refreshFail("children")
	} else {
		r.applyChildren(ctx, children, now)
		// Only a successful, complete listing is authoritative: a failed (or partial) one posts no roster, so an API blip never
		// retires a live tenant.
		r.postRoster(ctx, children, now)
	}
	defs, invalid, err := r.Parent.MeterDefinitions(ctx)
	if err != nil {
		r.Log.Error(err, "cannot list the meter definitions; keeping the known ones")
		r.Metrics.refreshFail("meterdefinitions")
	} else {
		r.mu.Lock()
		r.defs = defs
		r.mu.Unlock()
		r.Metrics.setDefs(len(defs), invalid)
	}
	kinds, err := r.Parent.KindMap(ctx)
	if err != nil {
		r.Log.Error(err, "cannot read the blueprint records; keeping the known mapping")
		r.Metrics.refreshFail("records")
	} else {
		r.mu.Lock()
		r.kinds = kinds
		r.mu.Unlock()
	}
	r.mu.Lock()
	r.lastRefresh = now
	tenants := make([]string, 0, len(r.closing))
	for t := range r.closing {
		tenants = append(tenants, t)
	}
	r.mu.Unlock()
	sort.Strings(tenants)
	for _, t := range tenants {
		if r.endTenant(ctx, t, now) {
			r.mu.Lock()
			delete(r.closing, t)
			r.mu.Unlock()
		}
	}
}

func (r *Reader) applyChildren(ctx context.Context, children []Child, now time.Time) {
	r.mu.Lock()
	seen := map[types.UID]bool{}
	var fresh []*childState
	var noCred []Child
	for _, c := range children {
		uid := types.UID(c.UID)
		seen[uid] = true
		st := r.states[uid]
		if st == nil {
			acc := NewAccumulator(r.Cfg.Window, r.Cfg.Poll)
			acc.NotBefore = r.Cfg.Since
			st = &childState{acc: acc, nextPoll: now.Add(r.jitter())}
			// A poll is due on the first tick after poll+jitter, so the real spacing can reach
			// poll+jitter+tick: that is still continuous.
			st.acc.MaxGap = 2 * (r.Cfg.Poll + r.Cfg.Jitter + r.Cfg.Tick)
			if r.Cfg.SampleWindow > 0 {
				st.sacc = NewAccumulator(r.Cfg.SampleWindow, r.Cfg.Poll)
				st.sacc.NotBefore = r.Cfg.Since
				st.sacc.MaxGap = st.acc.MaxGap
			}
			r.states[uid] = st
			fresh = append(fresh, st)
		}
		st.mu.Lock()
		st.child = c
		st.mu.Unlock()
		if c.Access == nil {
			noCred = append(noCred, c)
		}
	}
	var gone []Child
	for uid, st := range r.states {
		if !seen[uid] {
			gone = append(gone, st.child)
			delete(r.states, uid)
		}
	}
	live := map[string]bool{}
	for _, c := range children {
		live[c.Tenant] = true
	}
	for _, c := range gone {
		if !live[c.Tenant] {
			r.closing[c.Tenant] = struct{}{}
		}
	}
	r.mu.Unlock()
	r.Metrics.setChildren(len(children))
	// A child that is new says so before its first snapshot: a feed that never starts must not
	// look like a tenant that is not there.
	for _, st := range fresh {
		if st.child.Access != nil {
			r.heartbeat(ctx, st.child.Tenant, showback.StatusNeverObserved, "no snapshot yet", now)
		}
	}
	// A composition that publishes no usable childAccess is itself reported.
	for _, c := range noCred {
		r.heartbeat(ctx, c.Tenant, showback.StatusMissingAccess, "the composition publishes no status.childAccess", now)
	}
}

// postRoster tells showback which tenants are alive, so that the feeds of a deleted tenant stop being expected.
func (r *Reader) postRoster(ctx context.Context, children []Child, now time.Time) {
	seen := map[string]bool{}
	tenants := []string{}
	for _, c := range children {
		if c.Tenant != "" && !seen[c.Tenant] {
			seen[c.Tenant] = true
			tenants = append(tenants, c.Tenant)
		}
	}
	sort.Strings(tenants)
	if r.Cfg.DryRun {
		r.Log.Info("dry-run roster", "tenants", len(tenants))
		return
	}
	if err := r.Sink.PostRoster(ctx, showback.Roster{ObservedAt: now, Tenants: tenants}); err != nil {
		r.Metrics.postFail("roster")
		r.Log.Error(err, "roster not posted", "tenants", len(tenants))
	}
}

// heartbeat posts the status for both feeds.
func (r *Reader) heartbeat(ctx context.Context, tenant, status, detail string, now time.Time) {
	for _, feed := range []string{showback.FeedCompute, showback.FeedExternal} {
		r.heartbeatFeed(ctx, feed, tenant, status, detail, now)
	}
}

func (r *Reader) heartbeatFeed(ctx context.Context, feed, tenant, status, detail string, now time.Time) {
	if r.Cfg.DryRun {
		r.Log.Info("dry-run heartbeat", "feed", feed, "tenant", tenant, "status", status)
		return
	}
	if err := r.Sink.PostHeartbeat(ctx, showback.Heartbeat{Feed: feed, Tenant: tenant, ObservedAt: now, Status: status, Detail: detail}); err != nil {
		r.Metrics.postFail("heartbeat")
		r.Log.Error(err, "heartbeat not posted", "feed", feed, "tenant", tenant, "status", status)
	}
}

// endTenant ends every open ledger row of a tenant whose child composition is gone. It reports
// whether that is done.
func (r *Reader) endTenant(ctx context.Context, tenant string, now time.Time) bool {
	if r.Cfg.DryRun {
		return true
	}
	open, err := r.Sink.OpenResources(ctx, tenant)
	if err != nil {
		r.Log.Error(err, "cannot read the open rows to end them; retried", "tenant", tenant)
		return false
	}
	revs := diffLedger(nil, open, now, r.Cfg.Window)
	if err := r.postRevisions(ctx, revs); err != nil {
		r.Log.Error(err, "cannot end the rows of a removed child; retried", "tenant", tenant)
		return false
	}
	r.Log.Info("ended the open rows of a removed child", "tenant", tenant, "rows", len(revs))
	return true
}

func (r *Reader) postRevisions(ctx context.Context, revs []showback.ResourceRevision) error {
	const batch = 500
	for len(revs) > 0 {
		n := min(batch, len(revs))
		if err := r.Sink.PostResources(ctx, revs[:n]); err != nil {
			return err
		}
		revs = revs[n:]
	}
	return nil
}

// snapshot is one complete read of a child.
type snapshot struct {
	pods        []corev1.Pod
	pvcs        []corev1.PersistentVolumeClaim
	comps       []unstructured.Unstructured
	objs        map[string][]unstructured.Unstructured
	usage       map[string]PodUsage
	haveMetrics bool
}

// poll takes one snapshot of one child and posts what follows from it.
func (r *Reader) poll(ctx context.Context, st *childState) {
	now := r.now()
	st.mu.Lock()
	child := st.child
	st.mu.Unlock()
	r.mu.Lock()
	defs, kinds := r.defs, r.kinds
	r.mu.Unlock()

	var snap *snapshot
	var fail *Failure
	for attempt := 0; attempt < 2; attempt++ {
		var api ChildAPI
		api, fail = r.session(ctx, st, child)
		if fail != nil {
			break
		}
		snap, fail = r.read(ctx, api, st, defs)
		if fail == nil || fail.Class != showback.StatusUnauthorized {
			break
		}
		// A 401 may be a rotated credential: forget this client, re-read the Secret once.
		st.mu.Lock()
		st.api, st.credHash = nil, [sha256.Size]byte{}
		st.mu.Unlock()
	}
	if fail != nil {
		st.mu.Lock()
		st.polled, st.kindObjs = true, nil
		st.mu.Unlock()
		r.Metrics.poll(fail.Class)
		r.Log.Info("child snapshot failed; no heartbeat, nothing is read as zero", "tenant", child.Tenant, "class", fail.Class, "detail", fail.Detail)
		r.heartbeat(ctx, child.Tenant, fail.Class, fail.Detail, now)
		return
	}

	counts := make(map[string]int, len(snap.objs))
	for k, items := range snap.objs {
		counts[k] = len(items)
	}
	st.mu.Lock()
	st.polled, st.kindObjs = true, counts
	st.mu.Unlock()

	rs, cinfo, comps := r.resolve(child, snap, kinds)

	// Compute.
	obs, pvcs := classifySample(rs, snap.pods, snap.pvcs, snap.usage, snap.haveMetrics)
	st.mu.Lock()
	st.acc.Add(now, obs, pvcs)
	closed, gaps := st.acc.Take(now, r.Cfg.Grace, r.Cfg.MaxLate)
	var tagsByComp map[string]map[string]string
	if len(r.Cfg.TagKeys) > 0 {
		tagsByComp = r.compositionTags(child, snap)
		st.recordTags(now, tagsByComp, 3*r.Cfg.Window+r.Cfg.MaxLate)
		st.stampTags(closed)
	}
	st.pending = append(st.pending, closed...)
	if st.sacc != nil {
		st.sacc.Add(now, obs, pvcs)
		sclosed, _ := st.sacc.Take(now, r.Cfg.Grace, r.Cfg.MaxLate)
		st.spending = append(st.spending, sclosed...)
	}
	st.mu.Unlock()
	if gaps > 0 {
		r.Metrics.gaps(gaps)
		r.Log.Error(errors.New("window not sampled after its end"), "window not written, never zero-filled", "tenant", child.Tenant, "windows", gaps)
	}
	r.flush(ctx, st, child.Tenant, now)
	r.flushSamples(ctx, st, child.Tenant, now)

	// External.
	var ledgerTags map[string]map[string]string
	if r.Cfg.TagResources {
		ledgerTags = tagsByComp
	}
	ext := buildExternal(child.Tenant, r.Cfg.Org, child, comps, cinfo, defs, snap.objs, ledgerTags)
	if ext.extractFailed > 0 {
		r.Metrics.extractFailed(ext.extractFailed)
	}
	extOK := r.syncLedger(ctx, child.Tenant, ext, now)

	r.Metrics.poll(showback.StatusOK)
	r.heartbeatFeed(ctx, showback.FeedCompute, child.Tenant, showback.StatusOK, "", now)
	if extOK {
		r.heartbeatFeed(ctx, showback.FeedExternal, child.Tenant, showback.StatusOK, "", now)
	}
}

// session returns the client of the child, re-reading the Secret on every poll. The client is
// reused while the kubeconfig bytes are unchanged; a changed credential re-probes pod metrics.
func (r *Reader) session(ctx context.Context, st *childState, child Child) (ChildAPI, *Failure) {
	kc, err := r.Parent.Kubeconfig(ctx, child.Namespace, child.Access.SecretRef)
	if err != nil {
		if errors.Is(err, ErrNoCredential) {
			return nil, &Failure{Class: showback.StatusMissingAccess, Detail: err.Error()}
		}
		return nil, &Failure{Class: showback.StatusUnreachable, Detail: "cannot read the credential Secret on the parent"}
	}
	h := sha256.Sum256(kc)
	st.mu.Lock()
	api, same := st.api, st.api != nil && st.credHash == h
	st.mu.Unlock()
	if same {
		clear(kc)
		return api, nil
	}
	api, err = r.Open.Open(kc)
	clear(kc)
	if err != nil {
		var f *Failure
		if errors.As(err, &f) {
			return nil, f
		}
		return nil, &Failure{Class: showback.StatusMissingAccess, Detail: "the credential does not open a client"}
	}
	served := api.MetricsServed(ctx)
	st.mu.Lock()
	st.api, st.credHash, st.metrics = api, h, served
	st.mu.Unlock()
	r.Log.Info("child credential in use", "tenant", child.Tenant, "podMetrics", served)
	return api, nil
}

// read lists everything one snapshot needs. Any failure fails the whole snapshot.
func (r *Reader) read(ctx context.Context, api ChildAPI, st *childState, defs []MeterDefinition) (*snapshot, *Failure) {
	s := &snapshot{objs: map[string][]unstructured.Unstructured{}}
	var err error
	if s.pods, err = api.Pods(ctx); err != nil {
		return nil, classify(err, "pods")
	}
	if s.pvcs, err = api.PVCs(ctx); err != nil {
		return nil, classify(err, "persistentvolumeclaims")
	}
	if s.comps, err = api.Compositions(ctx); err != nil {
		return nil, classify(err, "compositions")
	}
	done := map[string]bool{}
	for _, d := range defs {
		k := d.KindKey()
		if done[k] {
			continue
		}
		done[k] = true
		items, err := api.Objects(ctx, d.Group, d.Kind)
		if errors.Is(err, ErrKindNotServed) {
			continue // not installed in this child: zero objects
		}
		if err != nil {
			return nil, classify(err, d.Kind)
		}
		s.objs[k] = items
	}
	st.mu.Lock()
	served := st.metrics
	st.mu.Unlock()
	if served {
		// A pod-metrics read that fails costs the basis, not the snapshot: requests still bill.
		if u, err := api.PodMetrics(ctx); err == nil {
			s.usage, s.haveMetrics = u, true
		} else {
			r.Metrics.metricsFallback()
		}
	}
	return s, nil
}

// resolve builds the attribution tables of a snapshot: composition id -> blueprint and version,
// and the composition objects (the child's own, plus the parent composition that stands for the
// child itself).
func (r *Reader) resolve(child Child, snap *snapshot, kinds map[string]KindEntry) (*resolver, map[string]compInfo, []unstructured.Unstructured) {
	rs := &resolver{comps: map[string]compInfo{}, kinds: kinds, platformNS: nsSet(r.Cfg.PlatformNamespaces), platformBP: r.Cfg.PlatformBlueprint,
		parentID: child.UID, parentVer: versionOf(child.APIVersion), parentExists: true}
	cinfo := map[string]compInfo{}
	for i := range snap.comps {
		u := &snap.comps[i]
		id := string(u.GetUID())
		e, ok := kinds[u.GetKind()]
		ci := compInfo{id: id, kind: u.GetKind(), version: versionOf(u.GetAPIVersion()), blueprint: e.Blueprint, adapter: e.Adapter, known: ok}
		rs.comps[id], cinfo[id] = ci, ci
	}
	pi := compInfo{id: child.UID, kind: child.Kind, version: versionOf(child.APIVersion), blueprint: r.Cfg.PlatformBlueprint, known: true}
	cinfo[child.UID] = pi
	p := &unstructured.Unstructured{}
	p.SetName(child.Name)
	p.SetNamespace(child.Namespace)
	p.SetKind(child.Kind)
	p.SetUID(types.UID(child.UID))
	p.SetCreationTimestamp(metaTime(child.Created))
	if child.Deleting != nil {
		p.SetDeletionTimestamp(metaTimePtr(*child.Deleting))
	}
	comps := append(append([]unstructured.Unstructured{}, snap.comps...), *p)
	return rs, cinfo, comps
}

// compositionTags reads the configured tags of every composition of the snapshot, and of the parent composition that stands for the
// child itself (its platform namespaces). The refused values are counted.
func (r *Reader) compositionTags(child Child, snap *snapshot) map[string]map[string]string {
	out := map[string]map[string]string{}
	add := func(id string, labels map[string]string) {
		t, dropped := PickTags(labels, r.Cfg.TagKeys)
		for reason, n := range dropped {
			r.Metrics.tagDropped(reason, n)
		}
		if t != nil {
			out[id] = t
		}
	}
	for i := range snap.comps {
		add(string(snap.comps[i].GetUID()), snap.comps[i].GetLabels())
	}
	add(child.UID, child.Labels)
	return out
}

// flush posts the closed windows of a child. A transient failure keeps them for the next poll; a
// refusal (4xx) or a window older than the late limit is dropped and counted.
func (r *Reader) flush(ctx context.Context, st *childState, tenant string, now time.Time) {
	st.mu.Lock()
	pending := st.pending
	st.pending = nil
	st.mu.Unlock()
	var keep []Closed
	for i, c := range pending {
		if r.Cfg.DryRun {
			r.Log.Info("dry-run window", "tenant", tenant, "windowStart", c.Start, "rows", len(c.Rows))
			continue
		}
		recs := UsageRecords(c, r.Cfg.Org, r.Cfg.Source, tenant)
		StampTenure(recs, r.Cfg.Tenure)
		err := r.postBatches(ctx, recs)
		if err == nil {
			err = r.Sink.PostObserved(ctx, ObservedRows(c, tenant))
		}
		if err == nil {
			r.Metrics.windowWritten(len(recs))
			continue
		}
		var perm *showback.PermanentError
		if errors.As(err, &perm) {
			r.Metrics.postFail("usage_permanent")
			r.Log.Error(err, "showback refused the window; not retried", "tenant", tenant, "windowStart", c.Start)
			continue
		}
		r.Metrics.postFail("usage_transient")
		if now.After(c.End.Add(3 * r.Cfg.MaxLate)) {
			r.Metrics.gaps(1)
			r.Log.Error(err, "window dropped after the late limit", "tenant", tenant, "windowStart", c.Start)
			continue
		}
		r.Log.Error(err, "post failed; retried next poll", "tenant", tenant, "windowStart", c.Start)
		keep = append(keep, pending[i])
	}
	if len(keep) > 0 {
		st.mu.Lock()
		st.pending = append(keep, st.pending...)
		st.mu.Unlock()
	}
}

func (r *Reader) postBatches(ctx context.Context, recs []showback.UsageRecord) error {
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

// syncLedger diffs the snapshot against showback's open rows, posts the revisions and the
// observed external counts. It reports whether everything was posted (the external heartbeat
// waits for it).
func (r *Reader) syncLedger(ctx context.Context, tenant string, ext externalSnapshot, now time.Time) bool {
	if r.Cfg.DryRun {
		r.Log.Info("dry-run ledger", "tenant", tenant, "rows", len(ext.rows))
		return true
	}
	open, err := r.Sink.OpenResources(ctx, tenant)
	if err != nil {
		r.Metrics.postFail("open_resources")
		r.Log.Error(err, "cannot read showback's open rows; the external feed is not acknowledged", "tenant", tenant)
		return false
	}
	revs := diffLedger(ext.rows, open, now, r.Cfg.Window)
	if err := r.postRevisions(ctx, revs); err != nil {
		r.Metrics.postFail("resources")
		r.Log.Error(err, "cannot post the ledger revisions; the external feed is not acknowledged", "tenant", tenant)
		return false
	}
	r.Metrics.revisions(len(revs))
	if err := r.Sink.PostObserved(ctx, ObservedExternal(tenant, ext.counts, now, r.Cfg.Window)); err != nil {
		r.Metrics.postFail("observed")
		r.Log.Error(err, "cannot post the observed external counts; the external feed is not acknowledged", "tenant", tenant)
		return false
	}
	return true
}

// unit returns a uniform float in [0,1). The jitter only spreads polls; the system source keeps
// that spread independent between replicas without a seeded generator.
func unit() float64 {
	var b [8]byte
	if _, err := crand.Read(b[:]); err != nil {
		return 0.5
	}
	return float64(binary.BigEndian.Uint64(b[:])>>11) / (1 << 53)
}
