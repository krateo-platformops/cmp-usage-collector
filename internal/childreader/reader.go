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
	"maps"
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
	// RequestDefaults turns on the parent's LimitRange defaults for a container that states no request (docs/child-reader.md,
	// "Requests the parent adds"). Off: nothing is read and every figure is what it was.
	RequestDefaults bool
	// OrderTags puts the tags of a child's compositions on their compute records and ledger entries (ordertags.go). Off: no label is read.
	OrderTags bool
	// DryRun computes and logs, posts nothing.
	DryRun bool
	// Since is the instant this process became the sampler (it acquired the lease): nothing before it is this process's to account
	// for. Zero: no bound (one process, no lease).
	Since time.Time
	// Tenure is this process's tenure of the Lease (which Lease, when it was created, and its leaseTransitions when this process acquired
	// it): every usage record it posts carries it, so showback rates a piece only for the part no newer holder's piece of the same
	// Lease covers. nil: no Lease, or the tenure could not be read.
	Tenure *showback.Tenure
	// PlatformSelectors: label selectors of the programs that run for a child on the parent. Empty: the parent's pods are not read.
	PlatformSelectors []string
	// UseCeiling: what a container without a limit can be counted as using at most. Zero: no ceiling for it.
	UseCeiling Ceiling
	// UseFigures: what is done with the figures of use (metrics.k8s.io): UseOff, UseReport or UseBill. Empty is UseOff.
	UseFigures string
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
	if c.UseFigures == "" {
		c.UseFigures = UseOff
	}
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
	kindsReady  bool      // the blueprint records were read at least once by this process; no window is written from a snapshot before
	unreadable  string    // the unreadable records last reported (log once per change)
	emptySince  time.Time // since when the records read as empty while the mapping was not (zero: not now)
	emptyLogged time.Time // when that state was last logged: once at first, then once an hour
	lastRefresh time.Time
	closing     map[string]struct{} // tenants whose rows must be ended (their child is gone)
	absent      map[types.UID]int   // listings in a row that did not list a known child (a removal needs two, unless it was seen deleting)
	gates       map[string]*logGate // conditions that last: logged at first, then once an hour
	status      map[string]meterStatus
	orderTags   orderTagState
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
	// metrics: pod metrics served. Asked when the credential changes and, while the answer is no, again after metricsRecheck.
	metrics   bool
	metricsAt time.Time
	// visibility: how many of the running programs of the last snapshot had a use figure (visibleAll, visibleSome, visibleNone);
	// empty when there was no snapshot or nothing was running.
	visibility string
	// aboveCPU, aboveMem: by how much max(request, use) was above the requests in the last snapshot.
	aboveCPU, aboveMem float64
	// cutCPU, cutMem: use of the last snapshot above a limit or the ceiling.
	cutCPU, cutMem float64

	acc     *Accumulator
	pending []Closed

	// reqDef: the parent's request defaults for this child's namespace (Config.RequestDefaults).
	reqDef requestDefaultsState

	// The one-minute sample accumulator and its closed minutes, nil/empty when SampleWindow is 0.
	sacc     *Accumulator
	spending []Closed

	// refusedTags: the sets of tags (tagSet) that showback refused on ledger entries, and how many tags each has; refusedBy: the
	// capabilities of the showback that did. Used by poll only, and a child has one poll at a time.
	refusedTags map[string]int
	refusedBy   string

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
			st.pending = append(st.pending, st.acc.Drain()...)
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
		r.absent = map[types.UID]int{}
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
// keeps what was known: a parent API blip never makes a child disappear. An answer that is empty or partial
// where the last known one was not is treated the same way: it keeps what was known and is reported.
func (r *Reader) refresh(ctx context.Context) {
	now := r.now()
	children, unlabelled, err := r.Parent.Children(ctx)
	if err != nil {
		if log, since := r.gate("children_list", true, now); log {
			r.Log.Error(err, "cannot list the child compositions; keeping the known children", "since", since.Round(time.Second).String())
		}
		r.Metrics.refreshFail("children")
	} else {
		r.gate("children_list", false, now)
		children = r.keepKnown(children, unlabelled)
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
	kinds, unreadable, err := r.Parent.KindMap(ctx)
	if err != nil {
		if log, since := r.gate("records_read", true, now); log {
			r.Log.Error(err, "cannot read the blueprint records; keeping the known mapping", "since", since.Round(time.Second).String())
		}
		r.Metrics.refreshFail("records")
	} else {
		r.gate("records_read", false, now)
		r.applyKinds(kinds, unreadable)
	}
	r.refreshRequestDefaults(ctx, now)
	r.refreshOrderTags(ctx, now)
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

// keepKnown returns the listing with the children the reader already knows put back where the listing may be incomplete:
//   - a composition that is listed but whose namespace has no tenant label at this moment is not a removal: its child keeps its state, its
//     open windows and its rows;
//   - a child that is not listed at all is removed only when the listing that leaves it out is confirmed by the next one, unless the
//     child was seen deleting (a deletion timestamp): a listing that comes back empty or shorter for one read (a composition kind
//     changing version, for instance) is not a fact until it is read twice. The first time it is kept, counted and logged.
func (r *Reader) keepKnown(children []Child, unlabelled []string) []Child {
	listed := map[types.UID]bool{}
	for _, c := range children {
		listed[types.UID(c.UID)] = true
	}
	lost := map[types.UID]bool{}
	for _, uid := range unlabelled {
		lost[types.UID(uid)] = true
	}
	out := append([]Child(nil), children...)
	r.mu.Lock()
	keptLabel, keptAbsent := 0, 0
	for uid, st := range r.states {
		if listed[uid] {
			delete(r.absent, uid)
			continue
		}
		st.mu.Lock()
		known := st.child
		st.mu.Unlock()
		switch {
		case lost[uid]:
			out = append(out, known)
			keptLabel++
		case known.Deleting != nil:
			delete(r.absent, uid)
		default:
			r.absent[uid]++
			if r.absent[uid] < 2 {
				out = append(out, known)
				keptAbsent++
			} else {
				delete(r.absent, uid)
			}
		}
	}
	r.mu.Unlock()
	now := r.now()
	logLabel, sinceLabel := r.gate("children_unlabelled", keptLabel > 0, now)
	if keptLabel > 0 {
		r.Metrics.refreshFail("children_unlabelled")
		if logLabel {
			r.Log.Error(errors.New("namespace without tenant label"), "a known child is listed without its tenant label; keeping it, nothing is removed", "children", keptLabel, "since", sinceLabel.Round(time.Second).String())
		}
	}
	logAbsent, sinceAbsent := r.gate("children_shrunk", keptAbsent > 0, now)
	if keptAbsent > 0 {
		r.Metrics.refreshFail("children_shrunk")
		if logAbsent {
			r.Log.Error(errors.New("listing without a known child"), "a known child is not in the listing; kept until the next listing confirms it", "children", keptAbsent, "since", sinceAbsent.Round(time.Second).String())
		}
	}
	return out
}

// applyKinds replaces the Kind -> blueprint mapping with a fresh read, except where the read is empty or partial. unreadable names the
// blueprints whose record exists but cannot be read now (for instance while it is rewritten): their Kinds stay as they were. An empty
// read where the mapping was not empty is not a fact either (all records gone at once is a failed read): the known mapping stays.
func (r *Reader) applyKinds(kinds map[string]KindEntry, unreadable []string) {
	r.mu.Lock()
	known := r.kinds
	r.mu.Unlock()
	next := kinds
	partial := false
	if len(unreadable) > 0 {
		bad := map[string]bool{}
		for _, n := range unreadable {
			bad[n] = true
		}
		next = make(map[string]KindEntry, len(kinds))
		for k, e := range kinds {
			next[k] = e
		}
		for k, e := range known {
			if _, ok := next[k]; !ok && bad[e.Blueprint] {
				next[k] = e
				partial = true
			}
		}
	}
	emptied := len(kinds) == 0 && len(unreadable) == 0 && len(known) > 0
	if emptied {
		next = known
	}
	r.mu.Lock()
	r.kinds, r.kindsReady = next, true
	now := r.now()
	var since time.Duration
	logEmpty := false
	if emptied {
		if r.emptySince.IsZero() {
			r.emptySince = now
		}
		since = now.Sub(r.emptySince)
		if r.emptyLogged.IsZero() || now.Sub(r.emptyLogged) >= time.Hour {
			r.emptyLogged, logEmpty = now, true
		}
	} else {
		r.emptySince, r.emptyLogged = time.Time{}, time.Time{}
	}
	report := strings.Join(unreadable, ",")
	changed := report != r.unreadable
	r.unreadable = report
	r.mu.Unlock()
	if emptied {
		r.Metrics.refreshFail("records_empty")
		if logEmpty {
			// Logged at first and then once an hour, with the time since when, so that a state that does not end is not silent.
			r.Log.Error(errors.New("blueprint records read as empty"), "the blueprint records are empty where they were not; keeping the known mapping", "known", len(known), "since", since.Round(time.Second).String())
		}
	}
	if len(unreadable) > 0 {
		r.Metrics.refreshFail("records_partial")
		if changed {
			r.Log.Error(errors.New("blueprint records not readable"), "some blueprint records cannot be read now; keeping what was known of their Kinds", "records", len(unreadable), "kept", partial)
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
	refused, err := r.postRevisions(ctx, revs, open)
	for _, n := range refused {
		r.Metrics.orderTagsLeft(reasonRefused, n)
	}
	if err != nil {
		r.Log.Error(err, "cannot end the rows of a removed child; retried", "tenant", tenant)
		return false
	}
	r.Log.Info("ended the open rows of a removed child", "tenant", tenant, "rows", len(revs), "tagSetsRefused", len(refused))
	return true
}

// postRevisions posts ledger revisions; open are showback's open rows. refused: see postLedger.
func (r *Reader) postRevisions(ctx context.Context, revs, open []showback.ResourceRevision) (refused map[string]int, err error) {
	const batch = 500
	refused = map[string]int{}
	for len(revs) > 0 {
		n := min(batch, len(revs))
		ref, err := r.postLedger(ctx, revs[:n], open)
		maps.Copy(refused, ref)
		if err != nil {
			return refused, err
		}
		revs = revs[n:]
	}
	return refused, nil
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
	defs, kinds, ready := r.defs, r.kinds, r.kindsReady
	r.mu.Unlock()
	if !ready {
		// A window is written only from a complete snapshot. Until the blueprint records have been read once, a pod that names its
		// composition only by Kind cannot be attributed, and it must not be written as "no application": nothing is sampled, the poll
		// is retried at its next time.
		r.Metrics.poll("incomplete")
		if log, since := r.gate("records_not_read", true, now); log {
			r.Log.Error(errors.New("blueprint records not read yet"), "snapshot not taken: a window is written only from a complete snapshot", "tenant", child.Tenant, "since", since.Round(time.Second).String())
		}
		return
	}
	r.gate("records_not_read", false, now)

	if r.Cfg.RequestDefaults {
		// With the defaults on, the first read of the child's namespace decides what a container that states no request counts as: a
		// snapshot is not taken before it has answered (an answer of "refused" counts: it is shown, see refreshRequestDefaults).
		st.mu.Lock()
		waiting := !st.reqDef.known && !st.reqDef.unreadable
		st.mu.Unlock()
		if waiting {
			r.Metrics.poll("incomplete")
			if log, since := r.gate("limitranges-not-read/"+child.Tenant, true, now); log {
				r.Log.Info("snapshot not taken yet: the request defaults of the child's namespace are not read yet", "tenant", child.Tenant, "since", since.Round(time.Second).String())
			}
			return
		}
		r.gate("limitranges-not-read/"+child.Tenant, false, now)
	}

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
		st.polled, st.kindObjs, st.visibility, st.aboveCPU, st.aboveMem, st.cutCPU, st.cutMem = true, nil, "", 0, 0, 0, 0
		st.mu.Unlock()
		r.setVisibility()
		if refused(fail.Class) {
			// The alert of the chart counts this line: the child refuses the reader, so nothing is recorded for this time.
			r.Log.Error(errors.New("read refused"), ReadRefusedMarker+": the child refuses the reader; nothing is recorded for this time", "tenant", child.Tenant, "class", fail.Class, "detail", fail.Detail)
		}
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
	rs.ceiling = r.Cfg.UseCeiling
	if r.Cfg.RequestDefaults {
		win := int64(r.Cfg.Window / time.Second)
		if win <= 0 {
			win = 300
		}
		st.mu.Lock()
		// A sample covers the time since the previous one, so a change acts from the first sample that covers only the new window.
		d := st.reqDef.defaultsFor(st.acc.CoverStart(now).Unix(), win)
		st.mu.Unlock()
		rs.defaults = &d
	}

	// Compute.
	obs, pvcs := classifySample(rs, snap.pods, snap.pvcs, nil, false)
	// The platform's own programs on the parent, on the child's platform line. They are no program of the child's: they do not enter
	// its visibility.
	line := Bucket{CompositionID: child.UID, Blueprint: r.Cfg.PlatformBlueprint, Version: versionOf(child.APIVersion)}
	progObs, progUsed, progPVCs := programSample(line, r.programs(ctx, child), r.Cfg.UseCeiling)
	pvcs = append(pvcs, progPVCs...)
	if r.Cfg.UseFigures != UseOff {
		// Both readings of the same snapshot: what is billed, and what use would add to it.
		used, _ := classifySample(rs, snap.pods, snap.pvcs, snap.usage, snap.haveMetrics)
		allReq := append(append([]PodObs{}, obs...), progObs...)
		allUsed := append(append([]PodObs{}, used...), progUsed...)
		r.noteUse(st, child.Tenant, used, allReq, allUsed)
		if r.Cfg.UseFigures == UseBill {
			obs, progObs = billedByUse(used), billedByUse(progUsed)
		}
	}
	obs = append(obs, progObs...)
	orderTags, ledgerTags, ledgerTagsKnown, left := r.orderTagsOf(snap.comps)
	r.noteLeftOut(child, left, now)
	st.mu.Lock()
	st.acc.Tags = orderTags
	st.acc.Add(now, obs, pvcs)
	closed, gaps := st.acc.Take(now, r.Cfg.Grace, r.Cfg.MaxLate)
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
	ext := buildExternal(child.Tenant, r.Cfg.Org, child, comps, cinfo, defs, snap.objs)
	if ext.extractFailed > 0 {
		r.Metrics.extractFailed(ext.extractFailed)
	}
	r.tagLedger(st, &ext, orderTags, ledgerTags, ledgerTagsKnown)
	extOK := r.syncLedger(ctx, st, child.Tenant, ext, now)
	r.noteRefused(st, child, orderTags, now)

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
	served := false
	if r.Cfg.UseFigures != UseOff {
		served = api.MetricsServed(ctx)
	}
	st.mu.Lock()
	st.api, st.credHash, st.metrics, st.metricsAt = api, h, served, r.now()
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
	if r.Cfg.UseFigures != UseOff && r.metricsServed(ctx, api, st) {
		// A pod-metrics read that fails costs the basis, not the snapshot: requests still bill.
		if u, err := api.PodMetrics(ctx); err == nil {
			s.usage, s.haveMetrics = u, true
		} else {
			r.Metrics.metricsFallback()
			if errors.Is(err, ErrMetricsNotServed) {
				st.mu.Lock()
				st.metrics, st.metricsAt = false, r.now()
				st.mu.Unlock()
			}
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
func (r *Reader) syncLedger(ctx context.Context, st *childState, tenant string, ext externalSnapshot, now time.Time) bool {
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
	refused, err := r.postRevisions(ctx, revs, open)
	if len(refused) > 0 {
		if st.refusedTags == nil {
			st.refusedTags = map[string]int{}
		}
		maps.Copy(st.refusedTags, refused)
	}
	if err != nil {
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

// logGate is a condition that lasts: it is logged when it starts and then once an hour, with the time since when. The counters count every time.
type logGate struct{ since, last time.Time }

// gate reports whether a condition that is active at now is to be logged; an inactive condition is forgotten, so its next start logs again.
func (r *Reader) gate(key string, active bool, now time.Time) (log bool, since time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !active {
		delete(r.gates, key)
		return false, 0
	}
	if r.gates == nil {
		r.gates = map[string]*logGate{}
	}
	g := r.gates[key]
	if g == nil {
		r.gates[key] = &logGate{since: now, last: now}
		return true, 0
	}
	if now.Sub(g.last) >= time.Hour {
		g.last = now
		return true, now.Sub(g.since)
	}
	return false, now.Sub(g.since)
}

// refreshRequestDefaults reads, for every child, the LimitRange defaults of the namespace its composition lives in on the parent (where
// the child's pods run). A read that is refused or fails keeps the last known defaults (none when there never were any), is counted in
// child_reader_refresh_failures_total{what="limitranges"} and in child_reader_request_defaults_children{state="unreadable"}, and is
// logged at first and then once an hour: the figure is then what it was without the defaults, never silently so.
func (r *Reader) refreshRequestDefaults(ctx context.Context, now time.Time) {
	if !r.Cfg.RequestDefaults {
		return
	}
	lr, canRead := r.Parent.(LimitRangeReader)
	win := int64(r.Cfg.Window / time.Second)
	if win <= 0 {
		win = 300
	}
	r.mu.Lock()
	sts := make([]*childState, 0, len(r.states))
	for _, st := range r.states {
		sts = append(sts, st)
	}
	r.mu.Unlock()
	applied, none, unreadable, several := 0, 0, 0, 0
	for _, st := range sts {
		st.mu.Lock()
		ns, tenant := st.child.Namespace, st.child.Tenant
		st.mu.Unlock()
		var d RequestDefaults
		var err error
		switch {
		case !canRead:
			err = errors.New("the parent reader cannot read LimitRanges")
		case ns == "":
			err = errors.New("the child's composition names no namespace")
		default:
			d, err = lr.LimitRangeDefaults(ctx, ns)
		}
		st.mu.Lock()
		if err != nil {
			st.reqDef.refuse()
			st.mu.Unlock()
			unreadable++
			r.Metrics.refreshFail("limitranges")
			if log, since := r.gate("limitranges/"+tenant, true, now); log {
				r.Log.Error(err, "cannot read the LimitRanges of the child's namespace; keeping the last known request defaults (none if there were none): the figure is lower by what the defaults would add", "tenant", tenant, "namespace", ns, "since", since.Round(time.Second).String())
			}
			continue
		}
		st.reqDef.adopt(d, now.Unix(), win)
		if d.Several {
			several++
		}
		have := st.reqDef.active.Any() || (st.reqDef.next != nil && st.reqDef.next.Any())
		st.mu.Unlock()
		r.gate("limitranges/"+tenant, false, now)
		if log, since := r.gate("limitranges-several/"+tenant, d.Several, now); log {
			r.Log.Info("more than one LimitRange of the child's namespace sets the same request default: the lowest is counted, so the figure can be lower than what the parent reserved (one LimitRange per namespace gives the exact figure)", "tenant", tenant, "namespace", ns, "since", since.Round(time.Second).String())
		}
		if have {
			applied++
		} else {
			none++
		}
	}
	r.Metrics.setRequestDefaults(applied, none, unreadable, several)
}

// programs reads the platform programs of a child's namespace. What cannot be counted (a read that fails, programs that more than
// one child's selectors match) is left out of this snapshot, never the child's own programs, and said on every snapshot: the window
// is then too low, and the chart's alert counts the line.
func (r *Reader) programs(ctx context.Context, child Child) Programs {
	if len(r.Cfg.PlatformSelectors) == 0 || child.Namespace == "" {
		return Programs{}
	}
	p, err := r.readPrograms(ctx, child)
	if err != nil {
		r.Metrics.refreshFail("platform_programs")
		r.Log.Error(err, ProgramsMissingMarker+": the platform programs of the child cannot be read and are left out", "tenant", child.Tenant)
		return Programs{}
	}
	if p.Shared > 0 {
		r.Metrics.refreshFail("platform_programs_shared")
		r.Log.Error(errors.New("matched for more than one child"), ProgramsMissingMarker+": programs matched for more than one platform of a namespace are counted for none", "tenant", child.Tenant, "objects", p.Shared)
	}
	if p.Shared == 0 && len(p.Pods) == 0 && len(p.PVCs) == 0 {
		r.Metrics.refreshFail("platform_programs_none")
		r.Log.Error(errors.New("no program or claim matched"), ProgramsMissingMarker+": the platform program selectors match nothing for this child", "tenant", child.Tenant)
	}
	return p
}

func (r *Reader) readPrograms(ctx context.Context, child Child) (Programs, error) {
	l, ok := r.Parent.(ProgramLister)
	if !ok {
		return Programs{}, errors.New("the parent reader cannot read platform programs")
	}
	own, err := FillSelectors(r.Cfg.PlatformSelectors, child.Name, child.Fields)
	if err != nil {
		return Programs{}, err
	}
	sets := [][]string{own}
	r.mu.Lock()
	var others []Child
	for _, st := range r.states {
		st.mu.Lock()
		if st.child.Namespace == child.Namespace && st.child.UID != child.UID {
			others = append(others, st.child)
		}
		st.mu.Unlock()
	}
	r.mu.Unlock()
	sort.Slice(others, func(i, j int) bool { return others[i].UID < others[j].UID })
	for _, o := range others {
		sel, err := FillSelectors(r.Cfg.PlatformSelectors, o.Name, o.Fields)
		if err != nil {
			continue // that child reads none of its programs, so nothing of it can be counted twice
		}
		sets = append(sets, sel)
	}
	return l.PlatformPrograms(ctx, child.Namespace, sets, r.Cfg.UseFigures != UseOff)
}

// billedByUse marks the pods of a reading whose use is billed, so that a row says when some or none of them had a figure.
func billedByUse(obs []PodObs) []PodObs {
	for i := range obs {
		obs[i].ByUse = true
	}
	return obs
}
