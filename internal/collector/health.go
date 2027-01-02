package collector

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/health"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// HealthConfig is the health emission (docs/design.md, "Health"). nil in Config = off.
type HealthConfig struct {
	// Interval is the health window (the OpenStack chart's serviceContract.health.interval,
	// 1m): one row per tenant and component per window.
	Interval time.Duration
	// Tick is how often a window not yet written is attempted.
	Tick time.Duration
	// PerChildTimeout bounds one installation's evaluation (catalog + probes).
	PerChildTimeout time.Duration
	// ProbeTimeout is the per-operation timeout of each endpoint probe (the emitter's 5s).
	ProbeTimeout time.Duration
	// Concurrency bounds the installations evaluated at once.
	Concurrency int
	// Expected are the components every installation is expected to serve, by marker Service.
	Expected []health.Expected
}

// HealthWriter writes health rows (health.Writer: ClickHouse).
type HealthWriter interface {
	Write(ctx context.Context, rows []health.Record) error
}

// TenantHealth is one tenant's last evaluated health, for /status.
type TenantHealth struct {
	Tenant     string             `json:"tenant"`
	Service    string             `json:"service"` // the _service status
	Installs   []string           `json:"installs"`
	Components []health.Component `json:"components"`
}

// HealthState is the health emission's state, for /status. A write that failed is a failure
// here, in the metrics and in the log: never skipped silently.
type HealthState struct {
	Interval   string         `json:"interval"`
	Window     time.Time      `json:"window"`
	Written    bool           `json:"written"`
	Attempts   int            `json:"attempts"`
	LastResult string         `json:"lastResult,omitempty"` // success | failed | nothing_to_write
	LastReason string         `json:"lastReason,omitempty"`
	LastError  string         `json:"lastError,omitempty"`
	LastWrite  time.Time      `json:"lastWrite,omitempty"`
	Rows       int            `json:"rows"`
	Gaps       int            `json:"gaps"`
	Tenants    []TenantHealth `json:"tenants,omitempty"`
}

// Health failure reasons beyond the writer's.
const (
	ReasonHealthDiscovery = "discovery_failed"
	healthWriteMarker     = "cmp.health.write_failed"
)

// HealthRunnable is the health loop as a controller-runtime Runnable (leader-elected, like
// the usage loop): its own ticker, so a slow usage collection never delays a health window.
func (c *Collector) HealthRunnable() *HealthLoop { return &HealthLoop{c: c} }

// HealthLoop runs HealthTick until the context ends.
type HealthLoop struct{ c *Collector }

// Start implements manager.Runnable.
func (h *HealthLoop) Start(ctx context.Context) error {
	c := h.c
	cfg := c.Cfg.Health
	// A wiring error must end the start with a message, not with a nil dereference.
	if cfg == nil || c.HealthSink == nil {
		return errors.New("health loop started without its configuration or without a sink for the rows")
	}
	c.Log.Info("health emission started", "interval", cfg.Interval.String(), "tick", cfg.Tick.String(), "expected", expectedString(cfg.Expected))
	defer c.healthLanes().running.Wait()
	c.dispatchHealth(ctx)
	t := time.NewTicker(cfg.Tick)
	defer t.Stop()
	w := time.NewTicker(healthWriteEvery)
	defer w.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			c.dispatchHealth(ctx)
		case <-w.C:
			if c.healthReady() {
				c.writeHealth(ctx)
			}
		}
	}
}

const (
	healthWriteEvery = 500 * time.Millisecond
	// healthGather is how long finished tenants wait for the others, so that one insert carries them all when everybody answers.
	healthGather = 2 * time.Second
)

// healthRound is one health window: who has to be written, and how far each tenant is.
type healthRound struct {
	ws      time.Time
	tenants map[string]*healthOf
	since   time.Time // when the oldest rows not yet written were ready
	failed  bool      // the last write failed: the next one waits for the next tick
}

type healthOf struct {
	started, written bool
	rows             []health.Record
	health           TenantHealth
}

func (c *Collector) healthLanes() *lanes {
	c.healthOnce.Do(func() { c.healthSlots = newLanes(max(c.Cfg.Health.Concurrency, 1)) })
	return c.healthSlots
}

func expectedString(es []health.Expected) string {
	parts := make([]string, 0, len(es))
	for _, e := range es {
		parts = append(parts, strings.Join(e.Types, "|")+"="+e.Marker)
	}
	return strings.Join(parts, ",")
}

// HealthTick is one round of the loop, waited for: it evaluates the tenants the current window has no rows of yet and writes them.
func (c *Collector) HealthTick(ctx context.Context) {
	c.dispatchHealth(ctx)
	c.healthLanes().running.Wait()
	c.writeHealth(ctx)
}

// healthFailed records an attempt that wrote nothing.
func (c *Collector) healthFailed(ws time.Time, reason string, err error, rows int) {
	c.mu.Lock()
	hs := &c.health
	hs.Attempts++
	hs.LastResult, hs.LastReason, hs.LastError = "failed", reason, err.Error()
	c.mu.Unlock()
	c.Metrics.HealthWrites.WithLabelValues("failed", reason).Inc()
	// The fixed marker is what the platform Alert counts (templates/alert.yaml).
	c.Log.Error(err, fmt.Sprintf("%s reason=%s window=%s rows=%d", healthWriteMarker, reason, ws.Format(time.RFC3339), rows))
}

// healthRoundAt returns the round of window ws. A window that ends with a tenant unwritten is counted as a gap.
func (c *Collector) healthRoundAt(ws time.Time) *healthRound {
	c.mu.Lock()
	same := c.healthNow != nil && c.healthNow.ws.Equal(ws)
	c.mu.Unlock()
	if !same {
		c.healthWrite.Lock() // a write in flight still belongs to the window before
		defer c.healthWrite.Unlock()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	hs := &c.health
	hs.Interval = c.Cfg.Health.Interval.String()
	if r := c.healthNow; !same {
		if r != nil && !hs.Written {
			hs.Gaps++
			c.Metrics.HealthGaps.Inc()
			why := hs.LastError
			if why == "" {
				why = "no attempt completed in the window"
			}
			var missing []string
			for t, h := range r.tenants {
				if !h.written {
					missing = append(missing, t)
				}
			}
			sort.Strings(missing)
			c.Log.Error(errors.New(why), "health window ended without a write", "window", r.ws.Format(time.RFC3339), "reason", hs.LastReason, "tenants", strings.Join(missing, ","))
		}
		hs.Window, hs.Written, hs.Attempts, hs.Rows = ws, false, 0, 0
		c.healthNow = &healthRound{ws: ws, tenants: map[string]*healthOf{}}
	}
	c.healthNow.failed = false
	return c.healthNow
}

// dispatchHealth starts the evaluation of every tenant the current window has no rows of, and waits for none (lanes.go). A tenant's
// installations make one set of rows, so they are evaluated together; a tenant never waits for another.
func (c *Collector) dispatchHealth(ctx context.Context) {
	cfg := c.Cfg.Health
	now := c.now()
	ws, end := Window(now, cfg.Interval)
	r := c.healthRoundAt(ws)
	c.mu.Lock()
	written := c.health.Written
	c.mu.Unlock()
	if written {
		return
	}
	children, _, err := discovery.Discover(ctx, c.Cache, c.Cfg.Discovery)
	if err != nil {
		c.healthFailed(ws, ReasonHealthDiscovery, err, 0)
		return
	}
	type job struct {
		ch discovery.Child
		in discovery.Install
	}
	byTenant := map[string][]job{}
	for _, ch := range children {
		for _, in := range ch.Installs {
			byTenant[ch.Tenant] = append(byTenant[ch.Tenant], job{ch, in})
		}
	}
	var todo []string
	c.mu.Lock()
	for t := range r.tenants {
		if len(byTenant[t]) == 0 {
			delete(r.tenants, t) // gone since the window began
		}
	}
	for t := range byTenant {
		if r.tenants[t] == nil {
			r.tenants[t] = &healthOf{}
		}
		if !r.tenants[t].started {
			todo = append(todo, t)
		}
	}
	if len(byTenant) == 0 {
		hs := &c.health
		hs.Written, hs.LastResult, hs.LastReason, hs.LastError, hs.Rows, hs.Tenants = true, "nothing_to_write", "", "", 0, nil
		c.healthLast = nil
	}
	c.mu.Unlock()
	sort.Strings(todo)

	l := c.healthLanes()
	limit := min(cfg.PerChildTimeout, cfg.Interval/2)
	for _, t := range todo {
		jobs := byTenant[t]
		h := r.tenants[t]
		started := l.start(t, func() {
			wctx, cancel := context.WithTimeout(ctx, end.Sub(now))
			defer cancel()
			srcs := make([]health.Source, len(jobs))
			whole := make([]bool, len(jobs))
			var wg sync.WaitGroup
			for i, j := range jobs {
				wg.Add(1)
				go func() {
					defer wg.Done()
					whole[i] = l.run(wctx, j.ch.Key(j.in), limit, func(ctx context.Context) { srcs[i] = c.evaluateInstall(ctx, j.ch, j.in) })
				}()
			}
			wg.Wait()
			for _, ok := range whole {
				if !ok {
					return // shutting down, or the window is over: what was cut short says nothing about the installation
				}
			}
			comps := health.MergeTenant(srcs)
			var labels []string
			for _, s := range srcs {
				labels = append(labels, s.Label)
			}
			sort.Strings(labels)
			c.mu.Lock()
			defer c.mu.Unlock()
			h.rows = health.Rows(c.Cfg.Org, t, c.Cfg.Blueprint, ws, now, comps)
			h.health = TenantHealth{Tenant: t, Service: comps[len(comps)-1].Status, Installs: labels, Components: comps}
			if r.since.IsZero() {
				r.since = time.Now()
			}
		})
		if started {
			c.mu.Lock()
			h.started = true
			c.mu.Unlock()
		}
	}
}

// healthReady says whether finished tenants should be written now: everybody has finished, or they have waited long enough.
func (c *Collector) healthReady() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.healthNow
	if r == nil || r.failed || r.since.IsZero() {
		return false
	}
	for _, h := range r.tenants {
		if !h.written && h.rows == nil {
			return time.Since(r.since) >= healthGather
		}
	}
	return true
}

// writeHealth writes the rows of every tenant that has finished, in one insert. What could not be written is tried again with the next
// tick of the same window.
func (c *Collector) writeHealth(ctx context.Context) {
	c.healthWrite.Lock()
	defer c.healthWrite.Unlock()
	c.mu.Lock()
	r := c.healthNow
	var names []string
	for t, h := range r.tenants {
		if h.rows != nil && !h.written {
			names = append(names, t)
		}
	}
	sort.Strings(names)
	var rows []health.Record
	for _, t := range names {
		rows = append(rows, r.tenants[t].rows...)
	}
	r.since = time.Time{}
	c.mu.Unlock()
	if len(rows) == 0 || ctx.Err() != nil {
		return
	}
	if err := c.HealthSink.Write(ctx, rows); err != nil {
		reason := health.ReasonCHUnreachable
		var we *health.WriteError
		if errors.As(err, &we) {
			reason = we.Reason
		}
		c.mu.Lock()
		r.failed, r.since = true, time.Now()
		c.mu.Unlock()
		c.healthFailed(r.ws, reason, err, len(rows))
		return
	}

	now := c.now()
	c.mu.Lock()
	hs := &c.health
	last := map[string]TenantHealth{}
	all := true
	for t, h := range r.tenants { // a tenant not written yet keeps its last known health
		if prev, ok := c.healthLast[t]; ok {
			last[t] = prev
		}
		if h.rows != nil && slices.Contains(names, t) {
			h.written, last[t] = true, h.health
		}
		all = all && h.written
	}
	c.healthLast = last
	th := make([]TenantHealth, 0, len(last))
	for _, h := range last {
		th = append(th, h)
	}
	sort.Slice(th, func(i, j int) bool { return th[i].Tenant < th[j].Tenant })
	hs.Attempts++
	hs.Written, hs.LastResult, hs.LastReason, hs.LastError = all, "success", "", ""
	hs.LastWrite, hs.Tenants = now, th
	hs.Rows += len(rows)
	c.mu.Unlock()
	c.Metrics.HealthWrites.WithLabelValues("success", "").Inc()
	c.Metrics.HealthRows.Add(float64(len(rows)))
	c.Metrics.HealthLastWrite.Set(float64(now.Unix()))
	c.Metrics.HealthStatus.Reset()
	for _, t := range th {
		for _, comp := range t.Components {
			c.Metrics.HealthStatus.With(prometheus.Labels{"tenant": t.Tenant, "component": comp.Name, "status": comp.Status}).Set(1)
		}
	}
	c.Log.V(1).Info("health window written", "window", r.ws.Format(time.RFC3339), "rows", len(rows), "tenants", len(names), "all", all)
}

// evaluateInstall reads one installation's catalog with the READER credential (never the
// admin one, never bootstrapping it: that is the usage loop's job) and probes it.
func (c *Collector) evaluateInstall(ctx context.Context, ch discovery.Child, in discovery.Install) health.Source {
	cfg := c.Cfg.Health
	src := health.Source{Label: ch.VCluster + "/" + in.Namespace}
	input := health.Input{Interface: c.Cfg.OpenStackInterface}
	if input.Interface == "" {
		input.Interface = "internal"
	}
	for _, e := range cfg.Expected {
		if e.Marker == "" || ch.HasService(in.Namespace, e.Marker) {
			input.Expected = append(input.Expected, e)
		}
	}
	unavailable := func(reason, msg string) {
		if handedBack(ctx) {
			return // it is evaluated again
		}
		input.CatalogErr = msg
		c.Metrics.HealthCatalog.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, reason).Inc()
		c.Log.Info("health: catalog unavailable", "tenant", ch.Tenant, "namespace", ch.HostNamespace, "vcluster", ch.VCluster,
			"install", in.Namespace, "reason", reason, "detail", msg)
	}

	func() {
		// The reader credential is read from the parent-side store: the health loop never opens
		// the child (never reads its kubeconfig) and never reads the admin credential.
		data, _, err := c.Readers.Get(ctx, readerKey(ch, in))
		if errors.Is(err, store.ErrMissing) {
			unavailable(ReasonOpenRC, "the reader credential is not bootstrapped yet (the usage collection creates it)")
			return
		}
		if err != nil {
			unavailable(ReasonReaderStore, "reader credential store: "+err.Error())
			return
		}
		cr, perr := openstack.CredentialsFromOpenRC(data)
		cr.UserDomainID = strings.TrimSpace(string(data[readerSecretDomainID]))
		clear(data)
		if perr != nil {
			unavailable(ReasonOpenRC, "the reader credential is invalid: "+perr.Error())
			return
		}
		input.AuthURL = strings.TrimRight(cr.AuthURL, "/")
		osc := &openstack.Client{HTTP: c.HTTP, Map: ch.Mapper(), Interface: input.Interface}
		cat, err := osc.Catalog(ctx, cr)
		cr.Password = ""
		switch {
		case errors.Is(err, openstack.ErrInvalidCredential):
			unavailable(ReasonAuth, "Keystone refused the reader credential (re-bootstrapped by the usage collection)")
			return
		case errors.Is(err, openstack.ErrNoProject):
			unavailable(ReasonAuth, err.Error())
			return
		case err != nil:
			unavailable(ReasonOpenStack, "Keystone: "+err.Error())
			return
		}
		for _, s := range cat {
			cs := health.CatalogService{Type: s.Type, Name: s.Name}
			for _, ep := range s.Endpoints {
				cs.Endpoints = append(cs.Endpoints, health.Endpoint{Interface: ep.Interface, URL: ep.URL})
			}
			input.Catalog = append(input.Catalog, cs)
		}
	}()

	p := &health.Prober{Map: ch.Mapper(), Timeout: cfg.ProbeTimeout, DialContext: c.HealthDial}
	src.Components = health.WithoutService(health.Evaluate(input, func(u string) (string, string) { return p.Probe(ctx, u) }))
	return src
}

// HealthStatus returns the health emission's state (nil when off).
func (c *Collector) HealthStatus() *HealthState {
	if c.Cfg.Health == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	cp := c.health
	cp.Tenants = append([]TenantHealth(nil), c.health.Tenants...)
	return &cp
}

// healthDialer is the type of Collector.HealthDial.
type healthDialer = func(ctx context.Context, network, addr string) (net.Conn, error)
