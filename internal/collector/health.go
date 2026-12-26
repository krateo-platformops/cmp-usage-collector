package collector

import (
	"context"
	"errors"
	"fmt"
	"net"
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
	c.HealthTick(ctx)
	t := time.NewTicker(cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			c.HealthTick(ctx)
		}
	}
}

func expectedString(es []health.Expected) string {
	parts := make([]string, 0, len(es))
	for _, e := range es {
		parts = append(parts, strings.Join(e.Types, "|")+"="+e.Marker)
	}
	return strings.Join(parts, ",")
}

// HealthTick writes the current health window once: every installation evaluated, rows
// consolidated per tenant, one insert. A failed insert is retried on the next tick of the same
// window; a window that ends unwritten is counted as a gap.
func (c *Collector) HealthTick(ctx context.Context) {
	cfg := c.Cfg.Health
	now := c.now()
	ws, _ := Window(now, cfg.Interval)

	c.mu.Lock()
	hs := &c.health
	hs.Interval = cfg.Interval.String()
	if !hs.Window.Equal(ws) {
		if !hs.Window.IsZero() && !hs.Written {
			hs.Gaps++
			c.Metrics.HealthGaps.Inc()
			why := hs.LastError
			if why == "" {
				why = "no attempt completed in the window"
			}
			c.Log.Error(errors.New(why), "health window ended without a write", "window", hs.Window.Format(time.RFC3339), "reason", hs.LastReason)
		}
		hs.Window, hs.Written, hs.Attempts = ws, false, 0
	}
	written := hs.Written
	c.mu.Unlock()
	if written {
		return
	}

	failed := func(reason string, err error, rows int) {
		c.mu.Lock()
		hs.Attempts++
		hs.LastResult, hs.LastReason, hs.LastError = "failed", reason, err.Error()
		c.mu.Unlock()
		c.Metrics.HealthWrites.WithLabelValues("failed", reason).Inc()
		// The fixed marker is what the platform Alert counts (templates/alert.yaml).
		c.Log.Error(err, fmt.Sprintf("%s reason=%s window=%s rows=%d", healthWriteMarker, reason, ws.Format(time.RFC3339), rows))
	}

	children, _, err := discovery.Discover(ctx, c.Cache, c.Cfg.Discovery)
	if err != nil {
		failed(ReasonHealthDiscovery, err, 0)
		return
	}

	type job struct {
		ch discovery.Child
		in discovery.Install
	}
	var jobs []job
	for _, ch := range children {
		for _, in := range ch.Installs {
			jobs = append(jobs, job{ch, in})
		}
	}
	if len(jobs) == 0 {
		c.mu.Lock()
		hs.Written, hs.LastResult, hs.LastReason, hs.LastError, hs.Rows, hs.Tenants = true, "nothing_to_write", "", "", 0, nil
		c.mu.Unlock()
		return
	}

	conc := cfg.Concurrency
	if conc < 1 {
		conc = 1
	}
	sem := make(chan struct{}, conc)
	srcs := make([]health.Source, len(jobs))
	var wg sync.WaitGroup
	for i, j := range jobs {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			srcs[i] = c.evaluateInstall(ctx, j.ch, j.in)
		}()
	}
	wg.Wait()

	byTenant := map[string][]health.Source{}
	for i, j := range jobs {
		byTenant[j.ch.Tenant] = append(byTenant[j.ch.Tenant], srcs[i])
	}
	tenants := make([]string, 0, len(byTenant))
	for t := range byTenant {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	var rows []health.Record
	var th []TenantHealth
	for _, t := range tenants {
		comps := health.MergeTenant(byTenant[t])
		rows = append(rows, health.Rows(c.Cfg.Org, t, c.Cfg.Blueprint, ws, now, comps)...)
		var labels []string
		for _, s := range byTenant[t] {
			labels = append(labels, s.Label)
		}
		sort.Strings(labels)
		th = append(th, TenantHealth{Tenant: t, Service: comps[len(comps)-1].Status, Installs: labels, Components: comps})
	}

	if ctx.Err() != nil {
		return // shutting down: the probes were cut short and the window is not reported as failed
	}
	if err := c.HealthSink.Write(ctx, rows); err != nil {
		reason := health.ReasonCHUnreachable
		var we *health.WriteError
		if errors.As(err, &we) {
			reason = we.Reason
		}
		failed(reason, err, len(rows))
		return
	}

	c.mu.Lock()
	hs.Attempts++
	hs.Written, hs.LastResult, hs.LastReason, hs.LastError = true, "success", "", ""
	hs.LastWrite, hs.Rows, hs.Tenants = now, len(rows), th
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
	c.Log.V(1).Info("health window written", "window", ws.Format(time.RFC3339), "rows", len(rows), "tenants", len(th))
}

// evaluateInstall reads one installation's catalog with the READER credential (never the
// admin one, never bootstrapping it: that is the usage loop's job) and probes it.
func (c *Collector) evaluateInstall(ctx context.Context, ch discovery.Child, in discovery.Install) health.Source {
	cfg := c.Cfg.Health
	ctx, cancel := context.WithTimeout(ctx, cfg.PerChildTimeout)
	defer cancel()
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
