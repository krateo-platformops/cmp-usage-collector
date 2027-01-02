// Package collector is the collection loop: once per usage window, for every tenant child
// install, obtain a working READ-ONLY OpenStack credential (bootstrapping it with the admin
// openrc only when it is missing, invalid or due for rotation), measure OpenStack with it, stamp
// every sample with the parent's tenant and the window, post the records to showback, and
// cross-check the reported usage against what the host cluster sees the child use.
//
// Windows are aligned exactly like the blueprint's contract emitter (floor(now / interval)),
// and a record's id is showback's deterministicID over (org, tenant, blueprint, resource,
// metric, window start). So collecting a window again re-sends records with the same ids,
// which showback replaces instead of adding.
//
// Nothing that was not measured is ever written: an unreachable child, a missing credential or
// a failed API produce no record for what they cover, and are counted (metrics) and reported
// (/status, logs) instead. A window that ends without a complete collection is counted as a gap.
package collector

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/child"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/integrity"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// Capacity modes: what to do with the installation-level capacity rows.
const (
	CapacityTenant = "tenant"
	CapacityOff    = "off"
)

// Credential modes (status and the credential_mode metric).
const (
	ModeReader         = "reader"          // collected with the reader; the admin credential was not read
	ModeAdminBootstrap = "admin-bootstrap" // the admin credential was read once to (re)create the reader
	ModeFailed         = "failed"          // no working reader credential this attempt
)

// ReaderConfig is the read-only Keystone user the collector bootstraps in every installation.
type ReaderConfig struct {
	Username string
	DomainID string
	Role     string
	// OpenRCSecret is the admin openrc in the installation's child namespace, read only to
	// bootstrap or rotate. The reader credential itself is kept in the parent (Collector.Readers).
	OpenRCSecret string
	// RotationPeriod: rotate the reader's password when its stored credential is older (0 = only
	// when missing or invalid).
	RotationPeriod time.Duration
}

// Config is the collector's behaviour.
type Config struct {
	Org             string
	Blueprint       string
	Source          string
	Interval        time.Duration
	Tick            time.Duration
	PerChildTimeout time.Duration
	// Concurrency is how many installations are asked at once (see loop.go).
	Concurrency        int
	Capacity           string
	Discovery          discovery.Options
	OpenStackInterface string
	Reader             ReaderConfig
	Integrity          *integrity.Config // nil = off
	// IntegrityServiceName is written into the flag log line (the Alert matches it).
	IntegrityServiceName string
	// Health is the health emission (nil = off); it runs as its own loop (HealthRunnable).
	Health *HealthConfig
	// Instance is the kind of the blueprint instance an installation belongs to, in the child.
	Instance schema.GroupResource
	// FillMaxAge is how far back a window without figures is filled (0: never).
	FillMaxAge time.Duration
	// DeletedServersKept is how long the OpenStack installations keep deleted servers before they purge them (0: forever).
	DeletedServersKept time.Duration
	// ResourceRecords is one record per server, volume, snapshot and floating IP.
	ResourceRecords ResourceRecordsConfig
	// Samples is the one-minute utilization emission (nil = off); it runs as its own loop (SamplesRunnable).
	Samples *SamplesConfig
}

// Collector runs the loop.
type Collector struct {
	Cfg   Config
	Cache client.Reader // cached: namespaces, services
	Host  client.Reader // uncached: pods, PVCs, pod metrics (integrity)
	Child child.Opener
	// Readers keeps every installation's reader credential in the parent. Routine collections
	// read only it; the child (through its kubeconfig) is opened only to bootstrap or rotate.
	Readers store.Store
	// Windows keeps the usage windows that wait to be sent, in the parent, apart from the credentials.
	Windows store.Windows
	// Turn says which holder of the Lease this process is (turn.go); nil: there is no leader election.
	Turn    func(context.Context) (Turn, error)
	Sink    *showback.Client
	HTTP    *http.Client // for OpenStack APIs
	Log     logr.Logger
	Metrics *Metrics
	Now     func() time.Time
	// HealthSink receives the health rows (ClickHouse); HealthDial overrides the probes'
	// dialer (tests).
	HealthSink HealthWriter
	HealthDial healthDialer

	mu     sync.Mutex
	state  map[string]*InstallState
	health HealthState
	// The health loop's present window and its tenants' last health (health.go).
	healthNow   *healthRound
	healthLast  map[string]TenantHealth
	healthWrite sync.Mutex // held while rows are written and while a window ends
	healthOnce  sync.Once
	healthSlots *lanes
	samplesOnce sync.Once
	samples     *lanes
	// resources is, per tenant and installation, how many resources have rows of their own.
	resources map[string]map[string]int
	// published are the tag keys of the published list; nil until it was read once.
	published map[string]bool

	turnMu sync.Mutex
	myTurn *Turn

	poolsOnce sync.Once
	pool      *pools
}

// IntegrityState is one check's verdict plus its debounce.
type IntegrityState struct {
	integrity.Check
	Consecutive int  `json:"consecutive"`
	Flagged     bool `json:"flagged"`
}

// InstallState is what /status shows per installation. No credential, no usage value.
type InstallState struct {
	Tenant        string    `json:"tenant"`
	HostNamespace string    `json:"hostNamespace"`
	VCluster      string    `json:"vcluster"`
	Install       string    `json:"installNamespace"`
	Window        time.Time `json:"window"`
	Complete      bool      `json:"complete"`
	Posted        bool      `json:"posted"`
	Attempts      int       `json:"attempts"`
	LastResult    string    `json:"lastResult"`
	LastReason    string    `json:"lastReason,omitempty"`
	LastError     string    `json:"lastError,omitempty"`
	LastSuccess   time.Time `json:"lastSuccess,omitempty"`
	Records       int       `json:"records"`
	Gaps          int       `json:"gaps"`

	Credential      string    `json:"credential"`                // reader | admin-bootstrap | failed
	BootstrapCause  string    `json:"bootstrapCause,omitempty"`  // missing | invalid | rotation (last bootstrap)
	LastBootstrap   time.Time `json:"lastBootstrap,omitempty"`   // last time the admin credential was read
	ReaderRotatedAt time.Time `json:"readerRotatedAt,omitempty"` // the reader Secret's password age
	// ReaderCalls is the call matrix probed with the reader right after its last bootstrap.
	ReaderCalls []openstack.ProbeCall `json:"readerCalls,omitempty"`
	// Overprivileged lists calls the reader can make that the upstream default policies keep
	// admin-only (someone granted it more): informational, the collector never uses them to widen.
	Overprivileged []string `json:"overprivileged,omitempty"`
	// Forbidden lists the calls refused to the reader this window (the admin-only capacity
	// calls): those rows are not written.
	Forbidden []string `json:"forbidden,omitempty"`
	Projects  int      `json:"projects"`

	IntegrityWindow time.Time        `json:"integrityWindow,omitempty"`
	HostSignals     *integrity.Host  `json:"hostSignals,omitempty"`
	Integrity       []IntegrityState `json:"integrity,omitempty"`

	// Instance says what is known of the blueprint instance (known, none, ambiguous, refused, unknown); CompositionID is its UID.
	Instance      string `json:"instance,omitempty"`
	CompositionID string `json:"compositionId,omitempty"`
	// Resources have rows of their own; PartsOverLimit are the project totals kept whole because of the maximum per tenant.
	Resources      int `json:"resources"`
	PartsOverLimit int `json:"partsOverLimit"`
	// TagsNotSent counts the tags left out, by reason. HeldParts wait for their tags or their instance, the oldest since HeldSince;
	// SentWhole were held until the tags of their resources could no longer be waited for; NotDelivered are lost, since the process started.
	TagsNotSent  map[string]int `json:"tagsNotSent,omitempty"`
	HeldParts    int            `json:"heldParts"`
	HeldSince    *time.Time     `json:"heldSince,omitempty"`
	SentWhole    *WholeParts    `json:"sentWhole,omitempty"`
	NotDelivered int            `json:"notDelivered"`
	// Windows without figures, per project and service: still to be filled; filled since the process started, of those with a minimum only;
	// and given up.
	WindowsOpen        int `json:"windowsOpen"`
	WindowsFilled      int `json:"windowsFilled"`
	WindowsMinimum     int `json:"windowsMinimum"`
	WindowsNotRecorded int `json:"windowsNotRecorded"`

	// Slow: the last attempt took long and did not complete, so the installation is asked in slots of its own.
	Slow bool `json:"slow"`

	loop *loopState
}

// loopState belongs to the collection loop alone (it is behind a pointer because Status copies InstallState).
type loopState struct {
	win    *windowState
	rev    string
	stored []byte
	dirty  bool        // win could not be stored yet
	read   bool        // the stored windows were read once, so what an earlier process sent is known
	slot   *slot       // the one this attempt runs in
	at     time.Time   // when the installation was asked
	gap    gapReport   // what became of gaps in this window
	kept   time.Time   // the last window that was measured in full and is held because showback did not take it
	first  time.Time   // the first window this process collects here
	lost   int         // parts lost in this window: no room to store them and showback did not take them, or stored content that does not decode
	whole  *WholeParts // held parts sent whole in this window
}

// Window returns the usage window containing t: [start, start+interval).
func Window(t time.Time, interval time.Duration) (time.Time, time.Time) {
	sec := int64(interval / time.Second)
	if sec <= 0 {
		sec = 300
	}
	start := time.Unix(t.Unix()/sec*sec, 0).UTC()
	return start, start.Add(time.Duration(sec) * time.Second)
}

func (c *Collector) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *Collector) stateFor(ch discovery.Child, in discovery.Install, ws time.Time) *InstallState {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.state == nil {
		c.state = map[string]*InstallState{}
	}
	k := ch.Key(in)
	st := c.state[k]
	if st == nil {
		st = &InstallState{Tenant: ch.Tenant, HostNamespace: ch.HostNamespace, VCluster: ch.VCluster, Install: in.Namespace, Window: ws, loop: &loopState{win: &windowState{}, first: ws}}
		c.state[k] = st
	}
	st.Tenant = ch.Tenant
	if !st.Window.Equal(ws) {
		switch held := st.heldIn(st.Window); {
		case st.Complete:
		case held > 0 && st.loop.kept.Equal(st.Window):
			c.Log.Info("usage window measured and kept: showback did not take it", "tenant", st.Tenant, "namespace", st.HostNamespace, "vcluster", st.VCluster,
				"install", st.Install, "window", st.Window.Format(time.RFC3339), "parts", held, "error", st.LastError)
		default:
			kind := "missed"
			if st.Posted || held > 0 {
				kind = "partial"
			}
			st.Gaps++
			c.Metrics.Gaps.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster, kind).Inc()
			c.Log.Info(markMissed+": usage window ended incomplete", "tenant", st.Tenant, "namespace", st.HostNamespace, "vcluster", st.VCluster,
				"install", st.Install, "window", st.Window.Format(time.RFC3339), "gap", kind, "reason", st.LastReason, "error", st.LastError)
		}
		st.Window, st.Complete, st.Posted, st.Attempts, st.loop.lost, st.loop.whole, st.loop.gap = ws, false, false, 0, 0, nil, gapReport{}
	}
	return st
}

// Failure reasons (metric label values).
const (
	ReasonKubeconfig     = "kubeconfig_missing"
	ReasonChildAPI       = "child_unreachable"
	ReasonOpenRC         = "credential_missing"
	ReasonBootstrap      = "reader_bootstrap_failed"
	ReasonReaderStore    = "reader_store_failed"
	ReasonAuth           = "openstack_auth"
	ReasonOpenStack      = "openstack_unreachable"
	ReasonPartial        = "partial"
	ReasonShowback       = "showback_unreachable"
	ReasonShowbackRef    = "showback_refused"
	ReasonWindowStore    = "window_store_failed"
	annRotatedAt         = "cmp.krateo.io/rotated-at"
	annUserID            = "cmp.krateo.io/keystone-user-id"
	annInstance          = "cmp.krateo.io/composition-id"
	bootstrapMissing     = "missing"
	bootstrapInvalid     = "invalid"
	bootstrapRotation    = "rotation"
	readerSecretDomainID = "OS_USER_DOMAIN_ID"
)

func (c *Collector) setMode(ch discovery.Child, st *InstallState, mode string) {
	c.mu.Lock()
	st.Credential = mode
	c.mu.Unlock()
	for _, m := range []string{ModeReader, ModeAdminBootstrap, ModeFailed} {
		v := 0.0
		if m == mode {
			v = 1
		}
		c.Metrics.CredentialMode.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, m).Set(v)
	}
}

type failure struct {
	reason string
	err    error
}

func (f *failure) Error() string { return f.reason + ": " + f.err.Error() }

func fail(reason string, err error) error { return &failure{reason: reason, err: err} }

func childReason(err error) string {
	switch {
	case errors.Is(err, child.ErrKubeconfigMissing):
		return ReasonKubeconfig
	default:
		return ReasonChildAPI
	}
}

// readerKey is the parent-side store key of an installation's reader credential.
func readerKey(ch discovery.Child, in discovery.Install) store.Key {
	return store.Key{HostNamespace: ch.HostNamespace, VCluster: ch.VCluster, InstallNamespace: in.Namespace}
}

// readerCredentials returns a working reader credential. It reads the parent-side store only;
// the child is opened (its kubeconfig read) only to bootstrap, when the stored credential is
// missing, refused by Keystone (401), or due for rotation. A Keystone that cannot be reached, or
// a store that cannot be read, is never a reason to read the kubeconfig or the admin credential.
func (c *Collector) readerCredentials(ctx context.Context, ch discovery.Child, in discovery.Install,
	osc *openstack.Client, st *InstallState, log logr.Logger) (openstack.Credentials, string, string, error) {
	rc := c.Cfg.Reader
	key := readerKey(ch, in)
	data, ann, err := c.Readers.Get(ctx, key)
	cause := ""
	switch {
	case errors.Is(err, store.ErrMissing):
		cause = bootstrapMissing
	case err != nil:
		return openstack.Credentials{}, "", "", fail(ReasonReaderStore, err)
	default:
		cr, perr := openstack.CredentialsFromOpenRC(data)
		cr.UserDomainID = strings.TrimSpace(string(data[readerSecretDomainID]))
		clear(data)
		rotated, terr := time.Parse(time.RFC3339, ann[annRotatedAt])
		switch {
		case perr != nil:
			cause = bootstrapInvalid
		case rc.RotationPeriod > 0 && (terr != nil || c.now().Sub(rotated) >= rc.RotationPeriod):
			cause = bootstrapRotation
		default:
			err := osc.Authenticate(ctx, cr)
			if err == nil {
				c.mu.Lock()
				st.ReaderRotatedAt = rotated
				c.mu.Unlock()
				return cr, ModeReader, ann[annInstance], nil
			}
			if !errors.Is(err, openstack.ErrInvalidCredential) {
				return openstack.Credentials{}, "", "", fail(ReasonOpenStack, err)
			}
			cause = bootstrapInvalid
		}
	}

	// Bootstrap: the one place the child kubeconfig and the admin credential are read.
	c.Metrics.KubeconfigReads.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, cause).Inc()
	sess, err := c.Child.Open(ctx, ch)
	if err != nil {
		return openstack.Credentials{}, "", "", fail(childReason(err), err)
	}
	adminData, _, err := sess.GetSecret(ctx, in.Namespace, rc.OpenRCSecret)
	if err != nil {
		if errors.Is(err, child.ErrSecretMissing) {
			return openstack.Credentials{}, "", "", fail(ReasonOpenRC, err)
		}
		return openstack.Credentials{}, "", "", fail(childReason(err), err)
	}
	admin, err := openstack.CredentialsFromOpenRC(adminData)
	clear(adminData)
	if err != nil {
		return openstack.Credentials{}, "", "", fail(ReasonOpenRC, err)
	}
	c.Metrics.AdminReads.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, cause).Inc()
	pw, err := openstack.NewPassword()
	if err != nil {
		return openstack.Credentials{}, "", "", fail(ReasonBootstrap, err)
	}
	userID, err := osc.Bootstrap(ctx, admin, openstack.Reader{Username: rc.Username, DomainID: rc.DomainID, Role: rc.Role}, pw)
	authURL := admin.AuthURL
	admin.Password = ""
	if err != nil {
		if errors.Is(err, openstack.ErrInvalidCredential) {
			return openstack.Credentials{}, "", "", fail(ReasonAuth, err)
		}
		return openstack.Credentials{}, "", "", fail(ReasonBootstrap, err)
	}
	// The child is open: read the instance too. Not being able to is no reason to go without a credential.
	askCtx, stop := context.WithTimeout(ctx, childAsk)
	found, ierr := c.lookupInstance(askCtx, sess, in)
	stop()
	if ierr != nil {
		log.Error(ierr, "the blueprint instance could not be read")
		if cause == bootstrapRotation {
			found = ann[annInstance] // the same installation: what was known still holds
		}
	}
	now := c.now().UTC()
	// Keystone first, then the store: if the store write fails, the stored password is the old
	// one, the next attempt is refused (401) and bootstraps again. Self-healing either way.
	if err := c.Readers.Put(ctx, key, map[string][]byte{
		"OS_AUTH_URL": []byte(authURL), "OS_USERNAME": []byte(rc.Username), "OS_PASSWORD": []byte(pw),
		readerSecretDomainID: []byte(rc.DomainID),
	}, map[string]string{annRotatedAt: now.Format(time.RFC3339), annUserID: userID, annInstance: found}); err != nil {
		return openstack.Credentials{}, "", "", fail(ReasonReaderStore, err)
	}
	reader := openstack.Credentials{AuthURL: authURL, Username: rc.Username, Password: pw, UserDomainID: rc.DomainID}
	c.Metrics.Bootstraps.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, cause).Inc()

	probe := osc.Probe(ctx, reader)
	var over, missing []string
	for _, p := range probe {
		c.Metrics.ReaderCall.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, p.Name).Set(b2f(p.Allowed))
		if p.Allowed && !p.Expected {
			over = append(over, p.Name)
		}
		if p.Needed && !p.Allowed {
			missing = append(missing, fmt.Sprintf("%s (HTTP %d)", p.Name, p.Status))
		}
	}
	c.mu.Lock()
	st.BootstrapCause, st.LastBootstrap, st.ReaderRotatedAt, st.ReaderCalls, st.Overprivileged = cause, now, now, probe, over
	c.mu.Unlock()
	log.Info("reader credential bootstrapped with the admin openrc", "cause", cause, "user", rc.Username, "keystoneUserId", userID,
		"overprivileged", strings.Join(over, ","), "neededButRefused", strings.Join(missing, ","))
	if len(missing) > 0 {
		log.Error(errors.New("the reader cannot make calls the collection needs"), "reader call matrix", "refused", strings.Join(missing, ", "))
	}
	return reader, ModeAdminBootstrap, found, nil
}

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}

// collectOne attempts one window of one installation. What it returns still has to be asked of the child, after the records were sent.
func (c *Collector) collectOne(ctx context.Context, ch discovery.Child, in discovery.Install, ws time.Time, st *InstallState) func(context.Context) {
	program := ctx // ends when the collector stops
	ctx, cancel := context.WithTimeout(ctx, c.attemptTimeout())
	defer cancel()
	began := time.Now()
	log := c.Log.WithValues("tenant", ch.Tenant, "namespace", ch.HostNamespace, "vcluster", ch.VCluster, "install", in.Namespace, "window", ws.Format(time.RFC3339))

	failed := func(reason string, err error) {
		c.mu.Lock()
		st.Attempts++
		st.LastResult, st.LastReason, st.LastError = "failed", reason, err.Error()
		c.mu.Unlock()
		c.Metrics.Collections.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, "failed").Inc()
		c.Metrics.Failures.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, reason).Inc()
		log.Error(err, "collection failed; nothing written for this install", "reason", reason)
	}

	lostBefore := st.loop.lost
	on := c.Cfg.ResourceRecords.Enabled
	if err := c.loadState(ctx, readerKey(ch, in), st, log); err != nil {
		c.Metrics.WindowStoreErrors.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Inc()
		if !on && !st.loop.read && ws.Equal(st.loop.first) {
			// The process before this one may have sent this window resource by resource. The total next to that would count twice.
			log.Info("it cannot be decided whether this window was already sent resource by resource; not sent until the stored windows can be read")
			failed(ReasonWindowStore, err)
			return nil
		}
		if on {
			failed(ReasonWindowStore, err)
			return nil
		}
		// Without records per resource no later window needs the stored ones, so they are no reason to send nothing. What is in memory stays.
		log.Error(err, "the stored windows could not be read; the totals are sent all the same")
	}
	if d := st.loop.win.Done; d != nil && d.Window == ws.Unix() && len(d.Pending) == 0 {
		// An earlier process sent this window, resource by resource. Reading it again could count a resource twice.
		c.setResources(ch.Tenant, ch.Key(in), d.Resources)
		c.mu.Lock()
		st.Complete, st.Posted, st.LastResult, st.LastReason, st.LastError = true, true, "success", "", ""
		c.mu.Unlock()
		log.Info("window was already sent by an earlier process; not read again")
		return nil
	}

	osc := &openstack.Client{HTTP: c.HTTP, Map: ch.Mapper(), Interface: c.Cfg.OpenStackInterface, Resources: c.resourceOptions()}
	// From here to the answer the installation is waited for; the sending below is not its doing.
	asked, answered := st.loop.slot.reading(ctx, c.slowAfter())
	defer answered()
	creds, mode, found, err := c.readerCredentials(asked, ch, in, osc, st, log)
	if err != nil {
		c.setMode(ch, st, ModeFailed)
		var f *failure
		if errors.As(err, &f) {
			failed(f.reason, f.err)
		} else {
			failed(ReasonOpenStack, err)
		}
		c.setSlow(program, st, time.Since(began) >= c.slowAfter(), log)
		return nil
	}
	c.setMode(ch, st, mode)
	ask := found == "" && mode == ModeReader
	if ask && on {
		found = c.findInstance(asked, ch, in, log)
	}
	inst := instanceFrom(found)
	if !on {
		inst.wait = false // the totals go out when they always did; a record whose instance is unknown carries none
	}

	st.loop.at = c.now()
	defer func() { creds.Password = "" }()
	res, err := osc.Collect(asked, creds)
	answered()
	if err != nil {
		if errors.Is(err, openstack.ErrInvalidCredential) {
			failed(ReasonAuth, err)
		} else {
			failed(ReasonOpenStack, err)
		}
		c.setSlow(program, st, time.Since(began) >= c.slowAfter(), log)
		return nil
	}
	// Measured up to here: how long showback takes says nothing about the installation.
	c.setSlow(program, st, len(res.Failures) > 0 && time.Since(began) >= c.slowAfter(), log)
	c.mu.Lock()
	st.Forbidden, st.Projects = res.Forbidden, res.Projects
	c.mu.Unlock()
	for _, f := range res.Forbidden {
		c.Metrics.Forbidden.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, f).Inc()
	}

	lock := c.tenantLock(ch.Tenant)
	lock.Lock()
	records, fnd, err := c.deliver(ctx, ch, in, ws, st, res, inst, log)
	lock.Unlock()
	if err != nil {
		var pe *showback.PermanentError
		if errors.As(err, &pe) {
			failed(ReasonShowbackRef, err)
		} else {
			failed(ReasonShowback, err)
		}
		// The attempt's time may be what ran out; what was measured is stored all the same.
		sctx, done := context.WithTimeout(context.WithoutCancel(ctx), storeTime)
		c.saveState(sctx, readerKey(ch, in), st, log)
		done()
		c.countLost(ch, st, lostBefore, log)
		c.showHeld(ch, st)
		return nil
	}
	c.Metrics.Records.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Add(float64(records))
	c.mu.Lock()
	st.Attempts++
	st.Records = records
	if records > 0 {
		st.Posted = true
	}
	c.mu.Unlock()

	// Filling needs the stored windows: without them nobody knows what an earlier process sent, or what this one did.
	if c.saveState(ctx, readerKey(ch, in), st, log) && st.loop.read {
		c.fill(ctx, ch, in, ws, st, osc, creds, inst, res, log)
		c.saveState(ctx, readerKey(ch, in), st, log)
	}
	c.countLost(ch, st, lostBefore, log)
	c.show(ch, st, inst, fnd)
	conds := c.conditions(st, fnd, len(res.Missing) == 0)
	later := func(ctx context.Context) {
		if ask && !on {
			if inst = instanceFrom(c.findInstance(ctx, ch, in, log)); inst.uid != "" {
				// The same records once more, now with the instance: their ids don't depend on it, so each takes the place of the one sent before.
				if _, _, err := c.deliver(ctx, ch, in, ws, st, res, inst, log); err != nil {
					log.Error(err, "this window's records stay without the instance; the next ones carry it")
				}
				c.saveState(ctx, readerKey(ch, in), st, log)
			}
			c.show(ch, st, inst, fnd)
		}
		if c.report(ctx, ch, in, ws, st, inst, conds, log) {
			c.saveState(ctx, readerKey(ch, in), st, log)
		}
	}

	c.crossCheck(ctx, ch, in, ws, st, res, log)

	if len(res.Failures) > 0 {
		msgs := make([]string, 0, len(res.Failures))
		for _, f := range res.Failures {
			msgs = append(msgs, f.String())
		}
		sort.Strings(msgs)
		c.mu.Lock()
		st.LastResult, st.LastReason, st.LastError = "partial", ReasonPartial, strings.Join(msgs, "; ")
		c.mu.Unlock()
		c.Metrics.Collections.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, "partial").Inc()
		c.Metrics.Failures.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, ReasonPartial).Inc()
		log.Info("partial collection: measured records posted, failed parts not written (retried this window)",
			"records", records, "failures", strings.Join(msgs, "; "))
		return later
	}

	now := c.now()
	c.mu.Lock()
	st.Complete = true
	st.LastResult, st.LastReason, st.LastError, st.LastSuccess = "success", "", "", now
	c.mu.Unlock()
	c.Metrics.Collections.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, "success").Inc()
	c.Metrics.LastSuccess.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Set(float64(now.Unix()))
	log.Info("window collected", "records", records, "credential", mode, "projects", res.Projects,
		"forbidden", strings.Join(res.Forbidden, ","), "absent", strings.Join(res.Absent, ","))
	return later
}

// heldIn is how many parts of a window wait to be sent.
func (st *InstallState) heldIn(window time.Time) int {
	n := 0
	for _, h := range st.loop.win.Held {
		if h.Window == window.Unix() {
			n++
		}
	}
	return n
}

func (c *Collector) countLost(ch discovery.Child, st *InstallState, before int, log logr.Logger) {
	n := st.loop.lost - before
	if n <= 0 {
		return
	}
	c.Metrics.NotDelivered.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Add(float64(n))
	c.mu.Lock()
	st.NotDelivered += n
	c.mu.Unlock()
	log.Error(errors.New("held usage given up"), "held usage is lost and missing from the costs", "parts", n)
}

// crossCheck evaluates the integrity checks once per window per install.
func (c *Collector) crossCheck(ctx context.Context, ch discovery.Child, in discovery.Install, ws time.Time, st *InstallState, res openstack.Result, log logr.Logger) {
	cfg := c.Cfg.Integrity
	if cfg == nil || c.Host == nil {
		return
	}
	c.mu.Lock()
	done := st.IntegrityWindow.Equal(ws)
	c.mu.Unlock()
	if done {
		return
	}
	h, err := integrity.Gather(ctx, c.Host, ch.HostNamespace, ch.VCluster, *cfg)
	if err != nil {
		log.Error(err, "integrity: host signals unavailable this window")
		c.Metrics.IntegrityErrors.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Inc()
		return
	}
	rep := integrity.Reported{Has: map[string]bool{}}
	for _, s := range res.Samples {
		rep.Has[s.Metric] = true
		switch s.Metric {
		case "instances.count":
			rep.Instances += s.Quantity
		case "vcpu.used":
			rep.VCPU += s.Quantity
		case "ram.used":
			rep.RAMMiB += s.Quantity
		case "storage.used":
			rep.StorageGiB += s.Quantity
		}
	}
	checks := integrity.Evaluate(*cfg, h, rep)

	lbl := []string{ch.Tenant, ch.HostNamespace, ch.VCluster}
	for sig, v := range map[string]float64{
		"compute_pods": float64(h.ComputePods), "compute_cpu_cores": h.CPUCores, "compute_mem_mib": h.MemMiB,
		"compute_cpu_request_cores": h.CPURequestCores, "compute_mem_request_mib": h.MemRequestMiB, "backing_pvc_gib": h.BackingGiB,
	} {
		c.Metrics.HostSignal.WithLabelValues(append(lbl, sig)...).Set(v)
	}
	for m, v := range map[string]float64{"instances": rep.Instances, "vcpu_used": rep.VCPU, "ram_used_mib": rep.RAMMiB, "storage_used_gib": rep.StorageGiB} {
		c.Metrics.Reported.WithLabelValues(append(lbl, m)...).Set(v)
	}

	c.mu.Lock()
	prev := map[string]IntegrityState{}
	for _, s := range st.Integrity {
		prev[s.Name] = s
	}
	var next []IntegrityState
	var flagged []IntegrityState
	for _, ck := range checks {
		s := IntegrityState{Check: ck}
		switch ck.State {
		case integrity.StateImplausible:
			s.Consecutive = prev[ck.Name].Consecutive + 1
		case integrity.StateNoSignal:
			// Not evidence either way: the streak neither grows nor resets.
			s.Consecutive = prev[ck.Name].Consecutive
		}
		s.Flagged = ck.State == integrity.StateImplausible && s.Consecutive >= cfg.ConsecutiveWindows
		next = append(next, s)
		if s.Flagged {
			flagged = append(flagged, s)
		}
	}
	st.Integrity, st.IntegrityWindow, st.HostSignals = next, ws, &h
	c.mu.Unlock()

	for _, s := range next {
		c.Metrics.IntegrityFlag.WithLabelValues(append(lbl, s.Name)...).Set(b2f(s.Flagged))
		if s.State == integrity.StateImplausible {
			c.Metrics.Implausible.WithLabelValues(append(lbl, s.Name)...).Inc()
		}
	}
	for _, s := range flagged {
		// The Body the platform Alert matches (helm templates/alert.yaml): a fixed marker, then
		// key=value pairs. Never a billing change: the records above are posted unchanged.
		log.Info(fmt.Sprintf("cmp.integrity.flagged check=%s tenant=%q namespace=%q vcluster=%q host=%v reported=%v limit=%v windows=%d service=%s",
			s.Name, ch.Tenant, ch.HostNamespace, ch.VCluster, s.Host, s.Reported, s.Limit, s.Consecutive, c.Cfg.IntegrityServiceName),
			"detail", s.Detail)
	}
	_ = in
}

// Collector-owned tag keys, written after the project's own tags so a project tag cannot
// impersonate them.
const (
	TagChild   = "cmp.krateo.io/child"
	TagProject = "cmp.krateo.io/openstack-project"
	// TagResourceTags says that a project's total was not split among its resources because their tags could not be read in time.
	TagResourceTags     = "cmp.krateo.io/resource-tags"
	ResourceTagsNotRead = "not-read"
)

// Status is the per-install state, for /status.
func (c *Collector) Status() []InstallState {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]InstallState, 0, len(c.state))
	for _, st := range c.state {
		out = append(out, *st)
	}
	sort.Slice(out, func(i, j int) bool {
		return fmt.Sprint(out[i].HostNamespace, out[i].VCluster, out[i].Install) < fmt.Sprint(out[j].HostNamespace, out[j].VCluster, out[j].Install)
	})
	return out
}
