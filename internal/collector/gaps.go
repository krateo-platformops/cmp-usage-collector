package collector

import (
	"context"
	"errors"
	"slices"
	"strings"
	"time"

	"github.com/go-logr/logr"

	"github.com/krateo-platformops/cmp-usage-collector/internal/discovery"
	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// Windows filled afterwards (docs/design.md).
//
// For every part the last window it was measured in is remembered, with its figures. When the part is measured again and windows lie in
// between, they become a gap. What can be proven about a gap is then recorded, marked; what cannot stays missing, and that is said.

// TagFilled marks a record of a window that was worked out afterwards: in full, or the least that is certain.
const (
	TagFilled      = "cmp.krateo.io/filled"
	FilledComplete = "complete"
	FilledMinimum  = "minimum"
	filledFinal    = "final"   // not recorded and never will be (metric and log only)
	filledUnknown  = "unknown" // somebody else may have measured them (metric only)
)

// TagProjectRow marks a project's own record, as against those of its resources. TagEnded marks the last record of a project and service:
// it is no longer there, so no later window is missing. It carries a zero, and a later record without it means that it is back.
const (
	TagProjectRow = "cmp.krateo.io/project-row"
	TagEnded      = "cmp.krateo.io/ended"
)

// The markers the Alerts match.
const (
	markMissed = "cmp.usage.window_missed"
	markGap    = "cmp.usage.window_gap"
)

// seenPart is the last measurement of a part.
type seenPart struct {
	Window int64     `json:"w"`
	At     int64     `json:"t"` // when it was read
	Q      []float64 `json:"q"`
}

// gapPart is a part's windows without a measurement: from the start of the first to the end of the last. Before and After are the
// measurements on both sides.
type gapPart struct {
	Project string   `json:"p"`
	Service string   `json:"s"`
	From    int64    `json:"from"`
	To      int64    `json:"to"`
	Before  seenPart `json:"a"`
	After   seenPart `json:"b"`
	// First: nothing of this gap was sent yet. Maybe are the resources of a request whose outcome is not known, MaybeTo the end of the
	// windows it was about. See blank.
	First   bool     `json:"first,omitempty"`
	Maybe   []string `json:"m,omitempty"`
	MaybeTo int64    `json:"mto,omitempty"`
	Minimum bool     `json:"min,omitempty"` // a window of it was recorded as a minimum
	Filled  int      `json:"n,omitempty"`   // windows recorded so far
}

func (g *gapPart) key() openstack.PartKey {
	return openstack.PartKey{ProjectID: g.Project, Service: g.Service}
}

// endPart is a project's service that is gone. Window is the first one without it.
type endPart struct {
	Project string `json:"p"`
	Service string `json:"s"`
	Window  int64  `json:"w"`
}

// gapReport is what one window has to say about gaps.
type gapReport struct {
	from, to       int64
	minimum, final int
}

func (r *gapReport) add(from, to int64) {
	if r.to == 0 || from < r.from {
		r.from = from
	}
	r.to = max(r.to, to)
}

func (c *Collector) step() int64 { return int64(c.Cfg.Interval / time.Second) }

func iso(unix int64) string { return time.Unix(unix, 0).UTC().Format(time.RFC3339) }

// note remembers what was measured in window ws, and finds the gaps that ended with it.
func (c *Collector) note(st *InstallState, res openstack.Result, ws time.Time, log logr.Logger) {
	w, now, step, at := st.loop.win, ws.Unix(), c.step(), st.loop.at.Unix()
	if c.Cfg.FillMaxAge <= 0 { // switched off: nothing is remembered, and what was is forgotten
		w.Seen, w.Listed, w.ListedAt, w.Gaps, w.Ended = nil, 0, 0, nil, nil
		return
	}
	fresh := w.Listed == 0 // nothing was ever measured here: there is no gap to begin with
	if fresh {
		w.began = now
	}
	if w.Seen == nil {
		w.Seen = map[string]seenPart{}
	}
	had := map[string]bool{}
	for _, p := range partsOf(res.Samples) {
		name := partName(p.key)
		had[name] = true
		before, known := w.Seen[name]
		if !known { // the project was not there when the projects were last listed
			before = seenPart{Window: w.Listed, At: w.ListedAt, Q: make([]float64, len(p.q))}
		}
		after := seenPart{Window: now, At: at, Q: p.q}
		if from := before.Window + step; !fresh && from < now {
			w.Gaps = append(w.Gaps, gapPart{Project: p.key.ProjectID, Service: p.key.Service, From: from, To: now, Before: before, After: after, First: true})
		}
		w.Seen[name] = after
	}
	for _, k := range res.Missing {
		name := partName(k)
		had[name] = true
		if _, known := w.Seen[name]; !known && !fresh {
			w.Seen[name] = seenPart{Window: w.Listed, At: w.ListedAt, Q: make([]float64, len(metricsOf(k.Service)))}
		}
	}
	for name, last := range w.Seen {
		if had[name] {
			continue
		}
		delete(w.Seen, name)
		project, service, _ := strings.Cut(name, "/")
		w.Ended = append(w.Ended, endPart{Project: project, Service: service, Window: max(now, last.Window+step)})
		if from := last.Window + step; from < now {
			c.giveUp(st, from, now, "the project or its service is no longer there", name, log)
		}
	}
	w.Ended = slices.DeleteFunc(w.Ended, func(e endPart) bool { return had[e.Project+"/"+e.Service] }) // it is back
	w.Listed, w.ListedAt = now, at
}

// sendEnded says which projects and services are gone. The record takes the place of none: in its window the part was not measured.
func (c *Collector) sendEnded(ctx context.Context, st *InstallState, s *sender, ws time.Time, log logr.Logger) {
	w := st.loop.win
	var recs []showback.UsageRecord
	var later []endPart
	for _, e := range w.Ended {
		if e.Window > ws.Unix() || len(recs) >= flushBatch {
			later = append(later, e)
			continue
		}
		k := openstack.PartKey{ProjectID: e.Project, Service: e.Service}
		for _, r := range s.whole(part{key: k, q: make([]float64, len(metricsOf(e.Service)))}, time.Unix(e.Window, 0).UTC()) {
			r.Tags[TagEnded] = "true"
			recs = append(recs, r)
		}
	}
	if len(recs) == 0 {
		return
	}
	if err := c.Sink.Post(ctx, recs); err != nil {
		log.Error(err, "the end of projects could not be sent; tried again next window", "records", len(recs))
		return
	}
	w.Ended = later
}

// joinSeen puts together what an earlier process noted (before) and what this one did while it could not read that.
func (c *Collector) joinSeen(w, before *windowState) {
	w.Gaps = append(append([]gapPart{}, before.Gaps...), w.Gaps...)
	w.Ended = append(append([]endPart{}, before.Ended...), w.Ended...)
	if before.Listed == 0 {
		return
	}
	if w.Listed == 0 {
		w.Listed, w.ListedAt, w.Seen = before.Listed, before.ListedAt, before.Seen
		return
	}
	for name, old := range before.Seen {
		now, ok := w.Seen[name]
		project, service, _ := strings.Cut(name, "/")
		if from := old.Window + c.step(); ok && from < w.began {
			w.Gaps = append(w.Gaps, gapPart{Project: project, Service: service, From: from, To: w.began, Before: old, After: now, First: true})
		}
	}
}

// giveUp says that windows of a part stay without figures.
func (c *Collector) giveUp(st *InstallState, from, to int64, why, part string, log logr.Logger) {
	n := int((to - from) / c.step())
	st.loop.gap.final += n
	st.loop.gap.add(from, to)
	c.Metrics.Filled.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster, filledFinal).Add(float64(n))
	c.mu.Lock()
	st.WindowsNotRecorded += n
	c.mu.Unlock()
	log.Error(errors.New(why), markGap+" how="+filledFinal+": usage of past windows is not recorded", "part", part, "from", iso(from), "to", iso(to), "windows", n)
}

// fill records what can be proven about the open gaps, oldest first. It runs after the current window was sent, in what is left of the
// attempt's time; what does not fit waits for the next window.
func (c *Collector) fill(ctx context.Context, ch discovery.Child, in discovery.Install, ws time.Time, st *InstallState, osc *openstack.Client, creds openstack.Credentials,
	inst instance, res openstack.Result, log logr.Logger) {
	w, step := st.loop.win, c.step()
	oldest := ws.Add(-c.Cfg.FillMaxAge).Unix()
	var open []gapPart
	since := map[openstack.PartKey]time.Time{}
	for _, g := range w.Gaps {
		if g.From < oldest {
			end := min(g.To, (oldest+step-1)/step*step)
			c.giveUp(st, g.From, end, "the windows are older than the limit for filling them", partName(g.key()), log)
			g.From, g.First = end, false
		}
		if g.From >= g.To {
			c.closed(st, g, log)
			continue
		}
		open = append(open, g)
		if t := time.Unix(g.Before.At, 0); since[g.key()].IsZero() || t.Before(since[g.key()]) {
			since[g.key()] = t
		}
	}
	w.Gaps = open
	defer c.showGaps(ch, st)
	s := c.newSender(ch, inst, res)
	if !inst.wait {
		c.sendEnded(ctx, st, s, ws, log)
	}
	if len(open) == 0 || inst.wait {
		return
	}
	asked, answered := st.loop.slot.reading(ctx, c.slowAfter())
	past, err := osc.History(asked, creds, since)
	answered()
	if err != nil {
		log.Error(err, "past usage could not be read; tried again next window", "gaps", len(open))
		return
	}
	budget := flushPerAttempt
	var left []gapPart
	for i, g := range open {
		if budget <= 0 || ctx.Err() != nil {
			left = append(left, open[i:]...)
			break
		}
		p := past[g.key()]
		if p.Err != nil {
			log.Error(p.Err, "past usage of a part could not be read; tried again next window", "part", partName(g.key()), "from", iso(g.From), "to", iso(g.To))
			left = append(left, g)
			continue
		}
		// What is open is stored before each request, so w.Gaps has to be right at any moment.
		rest := append(append([]gapPart{}, left...), g)
		at := len(rest) - 1
		w.Gaps = append(rest, open[i+1:]...)
		sent, done := c.fillOne(ctx, ch, in, st, s, p.Resources, &w.Gaps[at], budget, log)
		budget -= sent
		g = w.Gaps[at]
		if g.From < g.To {
			left = append(left, g)
			if !done {
				left = append(left, open[i+1:]...)
				break
			}
			continue
		}
		c.closed(st, g, log)
	}
	w.Gaps = left
}

// fillOne records windows of one gap and moves its beginning on. done is false when nothing more should be sent now.
func (c *Collector) fillOne(ctx context.Context, ch discovery.Child, in discovery.Install, st *InstallState, s *sender, rs []openstack.PastResource, g *gapPart, budget int, log logr.Logger) (sent int, done bool) {
	on, step, k := c.Cfg.ResourceRecords.Enabled, c.step(), g.key()
	how := FilledMinimum
	if k.Service == openstack.ServiceCompute && c.nonePurged(g) && provesAll(rs, g) {
		how = FilledComplete
	}
	rs, err := counted(k, rs, st.loop.win.Seen[partName(k)])
	if err != nil {
		log.Error(err, "past usage of a part is not clear; tried again next window", "part", partName(k))
		return 0, true
	}
	for g.From < g.To && budget > 0 {
		var batch []showback.UsageRecord
		end := g.From
		for ; end < g.To && len(batch) < min(flushBatch, budget); end += step {
			t := time.Unix(end, 0).UTC()
			p := part{key: k, q: make([]float64, len(metricsOf(k.Service)))}
			var then, all []openstack.Resource
			for i := range rs {
				all = append(all, rs[i].Resource)
				if !rs[i].At(t) {
					continue
				}
				then = append(then, rs[i].Resource)
				for j, m := range metricsOf(k.Service) {
					p.q[j] += rs[i].Use[m.name]
				}
			}
			var maybe []string
			if end < g.MaybeTo {
				maybe = append(maybe, g.Maybe...)
			}
			recs := s.whole(p, t)
			if on && len(then) <= c.Cfg.ResourceRecords.MaxPerTenant {
				recs, _ = s.split(p, t, then)
				if g.First && end == g.From {
					// The process before this one may have sent this very window and ended before it noted that. Its rows are replaced.
					for _, r := range all {
						maybe = append(maybe, r.ID)
					}
				}
			}
			recs = append(recs, s.blank(k, t, maybe, recs)...)
			for i := range recs {
				recs[i].Tags[TagFilled] = how
			}
			batch = append(batch, recs...)
		}
		// Which resources get rows is stored before they are sent: if this process ends in between, the next one may find others.
		before, beforeTo := g.Maybe, g.MaybeTo
		if on || len(before) > 0 {
			g.Maybe, g.MaybeTo = resourcesIn(k.ProjectID, batch, before), max(end, beforeTo)
			if !c.saveState(ctx, readerKey(ch, in), st, log) {
				g.Maybe, g.MaybeTo = before, beforeTo
				return sent, false
			}
		}
		if err := c.Sink.Post(ctx, batch); err != nil {
			if !keepable(err) {
				c.giveUp(st, g.From, g.To, err.Error(), partName(k), log)
				g.From = g.To
				return sent, true
			}
			if !maybeStored(err) {
				g.Maybe, g.MaybeTo = before, beforeTo
			}
			log.Error(err, "past windows could not be sent; tried again next window", "part", partName(k))
			return sent, false
		}
		n := int((end - g.From) / step)
		sent, budget = sent+len(batch), budget-len(batch)
		c.Metrics.Records.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster).Add(float64(len(batch)))
		c.Metrics.Filled.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster, how).Add(float64(n))
		c.mu.Lock()
		st.WindowsFilled += n
		if how == FilledMinimum {
			st.WindowsMinimum += n
		}
		c.mu.Unlock()
		if how == FilledMinimum {
			st.loop.gap.minimum += n
			st.loop.gap.add(g.From, end)
			g.Minimum = true
		}
		g.Filled += n
		g.From, g.First = end, false
		if g.From >= g.MaybeTo {
			g.Maybe, g.MaybeTo = nil, 0
		}
	}
	return sent, true
}

// closed says how a gap ended.
func (c *Collector) closed(st *InstallState, g gapPart, log logr.Logger) {
	switch {
	case g.Filled == 0: // given up, and said so
	case g.Minimum:
		log.Info(markGap+" how="+FilledMinimum+": past windows recorded with the least that is certain", "part", partName(g.key()), "to", iso(g.To), "windows", g.Filled)
	default:
		log.Info("past windows recorded in full", "part", partName(g.key()), "to", iso(g.To), "windows", g.Filled)
	}
}

// nonePurged: a server deleted in the gap is still listed. Where deleted servers are purged, one that lived only inside an older gap has
// left no trace, and the totals of both ends don't show it either.
func (c *Collector) nonePurged(g *gapPart) bool {
	kept := c.Cfg.DeletedServersKept
	return kept <= 0 || c.now().Sub(time.Unix(g.Before.At, 0)) < kept
}

// provesAll: every server is known for the whole gap, and the servers of both ends add up to what was measured there.
func provesAll(rs []openstack.PastResource, g *gapPart) bool {
	a, b := time.Unix(g.Before.At, 0), time.Unix(g.After.At, 0)
	for i := range rs {
		r := &rs[i]
		if r.Unsure && !r.Created.After(b) && (r.Ended.IsZero() || r.Ended.After(a)) {
			return false
		}
	}
	for _, side := range []struct {
		t time.Time
		q []float64
	}{{a, g.Before.Q}, {b, g.After.Q}} {
		for j, m := range metricsOf(g.Service) {
			sum := 0.0
			for i := range rs {
				if rs[i].At(side.t) {
					sum += rs[i].Use[m.name]
				}
			}
			if sum != side.q[j] {
				return false
			}
		}
	}
	return true
}

// counted leaves out the snapshots when the project's total does not count them, and refuses a list of volumes above that total.
func counted(k openstack.PartKey, rs []openstack.PastResource, now seenPart) ([]openstack.PastResource, error) {
	if k.Service != openstack.ServiceVolume {
		return rs, nil
	}
	if len(now.Q) != 1 {
		return nil, errors.New("the part's present total is not known")
	}
	var all, volumes float64
	var without []openstack.PastResource
	for _, r := range rs {
		all += r.Use["storage.used"]
		if !r.Optional {
			volumes += r.Use["storage.used"]
			without = append(without, r)
		}
	}
	switch {
	case all <= now.Q[0]:
		return rs, nil
	case volumes <= now.Q[0]:
		return without, nil
	}
	return nil, errors.New("the volumes add up to more than the project's total")
}

// showGaps puts the open gaps into /status and the metric.
func (c *Collector) showGaps(ch discovery.Child, st *InstallState) {
	windows := map[int64]bool{}
	for _, g := range st.loop.win.Gaps {
		for t := g.From; t < g.To; t += c.step() {
			windows[t] = true
		}
	}
	c.Metrics.OpenGaps.WithLabelValues(ch.Tenant, ch.HostNamespace, ch.VCluster).Set(float64(len(windows)))
	c.mu.Lock()
	st.WindowsOpen = len(windows)
	c.mu.Unlock()
}
