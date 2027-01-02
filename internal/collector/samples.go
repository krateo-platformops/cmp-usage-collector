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
				c.dispatchSamples(ctx, m)
			}
		}
	}
}

// SamplesTick is one minute of the loop, waited for.
func (c *Collector) SamplesTick(ctx context.Context, minute time.Time) {
	c.dispatchSamples(ctx, minute)
	c.samplesLanes().running.Wait()
}

func (c *Collector) samplesLanes() *lanes {
	c.samplesOnce.Do(func() {
		n := 4
		if c.Cfg.Samples != nil && c.Cfg.Samples.Concurrency > 0 {
			n = c.Cfg.Samples.Concurrency
		}
		c.samples = newLanes(n)
	})
	return c.samples
}

// dispatchSamples starts the minute's reading of every installation and waits for none (lanes.go). A minute is over before the next one
// begins: a figure read later is not this minute's.
func (c *Collector) dispatchSamples(ctx context.Context, minute time.Time) {
	interval := time.Minute
	if c.Cfg.Samples != nil && c.Cfg.Samples.Interval > 0 {
		interval = c.Cfg.Samples.Interval
	}
	children, _, err := discovery.Discover(ctx, c.Cache, c.Cfg.Discovery)
	if err != nil {
		c.Log.Error(err, "discovery failed; no samples this minute")
		c.Metrics.DiscoveryErrors.Inc()
		return
	}
	l := c.samplesLanes()
	for _, ch := range children {
		for _, in := range ch.Installs {
			key := ch.Key(in)
			if !l.start(key, func() {
				mctx, cancel := context.WithTimeout(ctx, interval*9/10)
				defer cancel()
				var s sampled
				ok := l.run(mctx, key, min(c.Cfg.PerChildTimeout, interval/3), func(ctx context.Context) { s = c.readSample(ctx, ch, in, minute) })
				switch {
				case ctx.Err() != nil: // shutting down
				case !ok:
					c.skipSample(ch, "late")
				default:
					c.sendSample(ctx, ch, in, minute, s)
				}
			}) {
				c.skipSample(ch, "late")
			}
		}
	}
}

func (c *Collector) skipSample(ch discovery.Child, reason string) {
	c.Metrics.SamplesSkipped.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster, reason).Inc()
}

// sampled is what one reading gave: rows, or why there are none.
type sampled struct {
	rows []showback.SampleRow
	skip string
	err  error  // logged
	what string // the line for err
}

func (c *Collector) readSample(ctx context.Context, ch discovery.Child, in discovery.Install, minute time.Time) sampled {
	data, _, err := c.Readers.Get(ctx, readerKey(ch, in))
	if errors.Is(err, store.ErrMissing) {
		return sampled{skip: "no_reader"}
	}
	if err != nil {
		return sampled{skip: "failed", err: err, what: "reader credential unreadable; no sample"}
	}
	cr, perr := openstack.CredentialsFromOpenRC(data)
	cr.UserDomainID = strings.TrimSpace(string(data[readerSecretDomainID]))
	clear(data)
	if perr != nil {
		return sampled{skip: "invalid_credential"}
	}
	osc := &openstack.Client{HTTP: c.HTTP, Map: ch.Mapper(), Interface: c.Cfg.OpenStackInterface, SkipCapacity: true}
	res, err := osc.Collect(ctx, cr)
	cr.Password = ""
	switch {
	case errors.Is(err, openstack.ErrInvalidCredential):
		return sampled{skip: "invalid_credential"}
	case err != nil:
		return sampled{skip: "failed", err: err, what: "OpenStack read failed; no sample"}
	case len(res.Failures) > 0:
		return sampled{skip: "partial"}
	}
	return sampled{rows: c.sampleRows(ch, minute, res.Samples)}
}

func (c *Collector) sendSample(ctx context.Context, ch discovery.Child, in discovery.Install, minute time.Time, s sampled) {
	log := c.Log.WithValues("tenant", ch.Tenant, "vcluster", ch.VCluster, "install", in.Namespace, "minute", minute.Format(time.RFC3339))
	if s.skip != "" {
		c.skipSample(ch, s.skip)
		if s.err != nil {
			log.Error(s.err, s.what)
		}
		return
	}
	if len(s.rows) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, c.Cfg.PerChildTimeout)
	defer cancel()
	if err := c.Sink.PostSamples(ctx, s.rows); err != nil {
		var pe *showback.PermanentError
		if errors.As(err, &pe) {
			c.skipSample(ch, "refused")
		} else {
			c.skipSample(ch, "failed")
		}
		log.Error(err, "samples not posted")
		return
	}
	c.Metrics.SamplesPosted.Add(float64(len(s.rows)))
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
