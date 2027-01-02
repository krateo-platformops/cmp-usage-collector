package collector

import (
	"context"
	"sync"
	"time"

	"github.com/go-logr/logr"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
)

// Every installation is collected on its own (docs/design.md, "Installations are asked independently").
//
// A tick starts one goroutine per installation that still has a window to complete and waits for none of them; an installation that is
// still being collected is left alone. Cfg.Concurrency bounds how many are asked at once; one that does not answer leaves its slot after
// a short first deadline (lanes.go). What is asked of the children after the records were sent has slots of its own.

// DefaultConcurrency is how many installations are asked at once when Config names no number.
const DefaultConcurrency = 8

type pools struct {
	*lanes
	ask chan struct{}
	// collecting are the installations being collected: their state belongs to their goroutine.
	collecting map[string]bool
	// tenants serialises the sending of one tenant's installations: they share the maximum of resources with rows of their own.
	tenants map[string]*sync.Mutex
}

func (c *Collector) pools() *pools {
	c.poolsOnce.Do(func() {
		n := c.Cfg.Concurrency
		if n < 1 {
			n = DefaultConcurrency
		}
		c.pool = &pools{lanes: newLanes(n), ask: make(chan struct{}, n), collecting: map[string]bool{}, tenants: map[string]*sync.Mutex{}}
	})
	return c.pool
}

// attemptTimeout bounds one installation's attempt. Whatever is configured, it stays well inside the window.
func (c *Collector) attemptTimeout() time.Duration {
	return min(c.Cfg.PerChildTimeout, c.Cfg.Interval/3)
}

// slowAfter is the first deadline: when an attempt leaves its normal slot, and from when on one that did not complete counts as slow.
func (c *Collector) slowAfter() time.Duration { return c.attemptTimeout() / firstDeadline }

// Start runs the loop until ctx ends (a controller-runtime Runnable, leader-elected).
func (c *Collector) Start(ctx context.Context) error {
	c.Log.Info("collector started", "interval", c.Cfg.Interval.String(), "tick", c.Cfg.Tick.String(), "org", c.Cfg.Org,
		"capacity", c.Cfg.Capacity, "reader", c.Cfg.Reader.Username, "rotation", c.Cfg.Reader.RotationPeriod.String(), "integrity", c.Cfg.Integrity != nil,
		"concurrency", cap(c.pools().normal), "attemptTimeout", c.attemptTimeout().String(), "fillMaxAge", c.Cfg.FillMaxAge.String(), "deletedServersKept", c.Cfg.DeletedServersKept.String())
	if c.attemptTimeout() < c.Cfg.PerChildTimeout {
		c.Log.Info("the time for one installation is shortened to a third of the window", "configured", c.Cfg.PerChildTimeout.String(), "used", c.attemptTimeout().String())
	}
	defer c.pools().running.Wait() // the attempts end with ctx
	c.dispatch(ctx)
	t := time.NewTicker(c.Cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			c.dispatch(ctx)
		}
	}
}

// Tick is one round of the loop, waited for: it attempts the current window of every installation that has not completed it yet.
func (c *Collector) Tick(ctx context.Context) {
	c.dispatch(ctx)
	c.pools().running.Wait()
}

// dispatch starts an attempt for every installation that needs one and is not being collected already. It waits for none of them.
func (c *Collector) dispatch(ctx context.Context) {
	p := c.pools()
	ws, _ := Window(c.now(), c.Cfg.Interval)
	children, skipped, err := discovery.Discover(ctx, c.Cache, c.Cfg.Discovery)
	if err != nil {
		c.Log.Error(err, "discovery failed; nothing collected this tick")
		c.Metrics.DiscoveryErrors.Inc()
		return
	}
	for _, s := range skipped {
		c.Log.Info("tenant namespace skipped", "namespace", s.Namespace, "reason", s.Reason)
		c.Metrics.Skipped.WithLabelValues(s.Namespace, "no_tenant").Inc()
	}
	c.refreshPublished(ctx)

	seen := map[string]bool{}
	for _, ch := range children {
		if len(ch.Installs) == 0 {
			c.Log.V(1).Info("child has no OpenStack installation", "tenant", ch.Tenant, "namespace", ch.HostNamespace, "vcluster", ch.VCluster)
			continue
		}
		for _, in := range ch.Installs {
			k := ch.Key(in)
			seen[k] = true
			c.mu.Lock()
			busy := p.collecting[k]
			p.collecting[k] = true
			c.mu.Unlock()
			if busy {
				continue
			}
			if c.stateFor(ch, in, ws).Complete {
				c.free(k)
				continue
			}
			p.running.Add(1)
			go func() {
				defer p.running.Done()
				defer c.free(k)
				c.attempt(ctx, ch, in)
			}()
		}
	}

	c.mu.Lock()
	for k, st := range c.state {
		if !seen[k] && !p.collecting[k] {
			delete(c.state, k)
			delete(c.resources[st.Tenant], k)
		}
	}
	c.mu.Unlock()
}

func (c *Collector) free(key string) {
	c.mu.Lock()
	delete(c.pools().collecting, key)
	c.mu.Unlock()
}

// attempt collects one installation once it has a slot. The window is the one that is current then.
func (c *Collector) attempt(ctx context.Context, ch discovery.Child, in discovery.Install) {
	p := c.pools()
	ws, _ := Window(c.now(), c.Cfg.Interval)
	st := c.stateFor(ch, in, ws)
	s := p.take(ctx, st.Slow)
	if s == nil {
		return
	}
	if now, _ := Window(c.now(), c.Cfg.Interval); !now.Equal(ws) {
		ws, st = now, c.stateFor(ch, in, now)
	}
	st.loop.slot = s
	later := c.collectOne(ctx, ch, in, ws, st)
	s.free()
	if later == nil {
		return
	}

	// It opens the child, and no record waits for it. A child that hangs costs its own installation at most twice childAsk.
	wait, cancel := context.WithTimeout(ctx, childAsk)
	defer cancel()
	select {
	case p.ask <- struct{}{}:
		defer func() { <-p.ask }()
	case <-wait.Done():
		c.Log.Info("no slot to ask the child; tried again next window", "tenant", ch.Tenant, "vcluster", ch.VCluster)
		return
	}
	one, done := context.WithTimeout(ctx, childAsk)
	defer done()
	later(one)
}

// setSlow says in which slots the installation is asked next time. An attempt that was cut short because the collector stops (ctx) says
// nothing about the installation: neither that it is slow nor that it answers again.
func (c *Collector) setSlow(ctx context.Context, st *InstallState, slow bool, log logr.Logger) {
	if ctx.Err() != nil {
		return
	}
	c.mu.Lock()
	was := st.Slow
	st.Slow = slow
	c.mu.Unlock()
	switch {
	case slow && !was:
		log.Info("the attempt took long and did not complete; the installation is asked apart from the others until it answers")
	case was && !slow:
		log.Info("the installation answers again; it is asked with the others")
	}
}

// tenantLock is held while an installation's records are made and sent.
func (c *Collector) tenantLock(tenant string) *sync.Mutex {
	c.mu.Lock()
	defer c.mu.Unlock()
	p := c.pools()
	if p.tenants[tenant] == nil {
		p.tenants[tenant] = &sync.Mutex{}
	}
	return p.tenants[tenant]
}
