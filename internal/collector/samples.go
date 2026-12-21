package collector

import (
	"context"
	"errors"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/krateo-platformops/cmp-usage-collector/internal/capwait"
	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// One-minute utilization samples of the OpenStack installations.
//
// The usage loop reads each installation once per billing window and writes one usage record per project and metric. This loop reads what
// a project USES (instances, vCPU, RAM, storage, floating IPs; never the installation-level capacity, which stays at the window) once a
// minute and posts the tenant's sum per metric to POST /v1/samples, a monitoring series showback never rates: the billing records, their
// window and their ids are exactly what they were without it.
//
// It never bootstraps or rotates the reader credential (the usage loop owns that, and reads the admin credential to do it): with no usable
// reader credential it writes nothing for that installation and counts it. A reading that failed for any project writes nothing for the
// installation, because a sum that is missing a project would mislead; nothing is ever zero-filled.

// SamplesConfig turns the loop on.
type SamplesConfig struct {
	// Interval is one minute; it is a field so a test can run the pass by hand.
	Interval time.Duration
	// Concurrency caps the installations read at once.
	Concurrency int
}

// SamplesLoop runs SamplesTick once a minute until the context ends.
type SamplesLoop struct {
	c *Collector
	// Gate, when set, holds the loop until showback announces usageSamples. Only this feature waits: the billing window is unaffected.
	Gate *SamplesGate
}

// SamplesRunnable is the sample loop as a controller-runtime Runnable (leader-elected, like the usage loop).
func (c *Collector) SamplesRunnable() *SamplesLoop { return &SamplesLoop{c: c} }

// SamplesGate holds back the sample loop, and the pod's readiness, until showback announces usageSamples. A showback that does not (yet)
// announce it is a rollout in progress or samples not yet switched on there: the process stays up, not ready and posting no sample, and
// the loop starts once it does. It is a Runnable that needs no leader election, so every replica is held, not only the leader, and
// it holds no Lease: the usage loop is never blocked by it.
type SamplesGate struct {
	// Waiter carries the question (Check, Definite) and the log; Start fills the rest.
	Waiter capwait.Waiter
	// Gauge is 1 while waiting (optional).
	Gauge prometheus.Gauge

	once sync.Once
	done chan struct{}
}

func (g *SamplesGate) init() { g.once.Do(func() { g.done = make(chan struct{}) }) }

// NeedLeaderElection implements manager.LeaderElectionRunnable.
func (g *SamplesGate) NeedLeaderElection() bool { return false }

// Start implements manager.Runnable: it returns once the capability is announced (or a stop), the loop being released by it.
func (g *SamplesGate) Start(ctx context.Context) error {
	g.init()
	w := g.Waiter
	w.State = func(waiting bool) {
		if g.Gauge != nil {
			g.Gauge.Set(map[bool]float64{true: 1, false: 0}[waiting])
		}
	}
	if err := w.Wait(ctx); err != nil {
		return nil // stopped while waiting
	}
	close(g.done)
	return nil
}

// Ready is the readiness check: an error until the capability is announced.
func (g *SamplesGate) Ready(*http.Request) error {
	g.init()
	select {
	case <-g.done:
		return nil
	default:
		return errors.New("waiting for showback to announce usageSamples")
	}
}

// Start implements manager.Runnable.
func (l *SamplesLoop) Start(ctx context.Context) error {
	c := l.c
	cfg := c.Cfg.Samples
	if g := l.Gate; g != nil {
		g.init()
		select {
		case <-ctx.Done():
			return nil
		case <-g.done:
		}
	}
	c.Log.Info("sample emission started", "interval", cfg.Interval.String(), "concurrency", cfg.Concurrency)
	var last time.Time
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-t.C:
			// The pass of a minute starts once the minute has begun, and runs once.
			if m := now.UTC().Truncate(cfg.Interval); m.After(last) {
				last = m
				c.SamplesTick(ctx, m)
			}
		}
	}
}

// SamplesTick reads every installation and posts the minute's samples.
func (c *Collector) SamplesTick(ctx context.Context, minute time.Time) {
	conc := 4
	if c.Cfg.Samples != nil && c.Cfg.Samples.Concurrency > 0 {
		conc = c.Cfg.Samples.Concurrency
	}
	children, _, err := discovery.Discover(ctx, c.Cache, c.Cfg.Discovery)
	if err != nil {
		c.Log.Error(err, "discovery failed; no samples this minute")
		c.Metrics.DiscoveryErrors.Inc()
		return
	}
	sem := make(chan struct{}, conc)
	var wg sync.WaitGroup
	for _, ch := range children {
		for _, in := range ch.Installs {
			sem <- struct{}{}
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				c.sampleOne(ctx, ch, in, minute)
			}()
		}
	}
	wg.Wait()
}

func (c *Collector) skipSample(ch discovery.Child, reason string) {
	c.Metrics.SamplesSkipped.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, reason).Inc()
}

func (c *Collector) sampleOne(ctx context.Context, ch discovery.Child, in discovery.Install, minute time.Time) {
	ctx, cancel := context.WithTimeout(ctx, c.Cfg.PerChildTimeout)
	defer cancel()
	log := c.Log.WithValues("tenant", ch.Tenant, "vcluster", ch.VCluster, "install", in.Namespace, "minute", minute.Format(time.RFC3339))

	data, _, err := c.Readers.Get(ctx, readerKey(ch, in))
	if errors.Is(err, store.ErrMissing) {
		c.skipSample(ch, "no_reader")
		return
	}
	if err != nil {
		c.skipSample(ch, "failed")
		log.Error(err, "reader credential unreadable; no sample")
		return
	}
	cr, perr := openstack.CredentialsFromOpenRC(data)
	cr.UserDomainID = strings.TrimSpace(string(data[readerSecretDomainID]))
	clear(data)
	if perr != nil {
		c.skipSample(ch, "invalid_credential")
		return
	}
	osc := &openstack.Client{HTTP: c.HTTP, Map: ch.Mapper(), Interface: c.Cfg.OpenStackInterface, SkipCapacity: true}
	res, err := osc.Collect(ctx, cr)
	cr.Password = ""
	if err != nil {
		if errors.Is(err, openstack.ErrInvalidCredential) {
			c.skipSample(ch, "invalid_credential")
		} else {
			c.skipSample(ch, "failed")
			log.Error(err, "OpenStack read failed; no sample")
		}
		return
	}
	if len(res.Failures) > 0 {
		c.skipSample(ch, "partial")
		return
	}
	rows := c.sampleRows(ch, minute, res.Samples)
	if len(rows) == 0 {
		return
	}
	if err := c.Sink.PostSamples(ctx, rows); err != nil {
		var pe *showback.PermanentError
		if errors.As(err, &pe) {
			c.skipSample(ch, "refused")
		} else {
			c.skipSample(ch, "failed")
		}
		log.Error(err, "samples not posted")
		return
	}
	c.Metrics.SamplesPosted.Add(float64(len(rows)))
}

// sampleRows is the tenant's sum, over the installation's projects, of each metric the projects use. Capacity rows are left out.
func (c *Collector) sampleRows(ch discovery.Child, minute time.Time, samples []openstack.Sample) []showback.SampleRow {
	type key struct{ metric, unit string }
	sum := map[key]float64{}
	for _, s := range samples {
		if s.Capacity {
			continue
		}
		sum[key{s.Metric, s.Unit}] += s.Quantity
	}
	keys := make([]key, 0, len(sum))
	for k := range sum {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].metric < keys[j].metric })
	out := make([]showback.SampleRow, 0, len(keys))
	for _, k := range keys {
		out = append(out, showback.SampleRow{Feed: showback.FeedExternal, Tenant: ch.Tenant, Metric: k.metric, Unit: k.unit, Minute: minute, Quantity: sum[k], Source: c.Cfg.Source})
	}
	return out
}
