package childreader

import (
	"context"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// metricsRecheck is how long a child that did not serve pod metrics is left before it is asked again.
const metricsRecheck = time.Minute

// ReadRefusedMarker starts the log line of a snapshot the child refused; the chart's alert matches it.
const ReadRefusedMarker = "cmp.usage.read_refused"

// What is done with the figures of use. UseOff: requests only, and no child is asked for them. UseReport: they are read and shown,
// requests are billed. UseBill: the larger of request and use is billed, never less than the request.
const (
	UseOff    = "off"
	UseReport = "report"
	UseBill   = "bill"
)

// FiguresMissingMarker starts the log line of a snapshot in which some running program had no use figure; an alert matches it.
const FiguresMissingMarker = "cmp.usage.figures_missing"

// How many of a child's running programs had a use figure.
const (
	visibleAll  = "all"
	visibleSome = "some"
	visibleNone = "none"
)

// refused: the child answered and said no. An unreachable child is not a refusal.
func refused(class string) bool {
	return class == showback.StatusForbiddenKind || class == showback.StatusUnauthorized
}

// metricsServed is the last answer, asked again when it was no and is older than metricsRecheck.
func (r *Reader) metricsServed(ctx context.Context, api ChildAPI, st *childState) bool {
	st.mu.Lock()
	served, at, tenant := st.metrics, st.metricsAt, st.child.Tenant
	st.mu.Unlock()
	now := r.now()
	if served || now.Sub(at) < metricsRecheck {
		return served
	}
	served = api.MetricsServed(ctx)
	st.mu.Lock()
	st.metrics, st.metricsAt = served, now
	st.mu.Unlock()
	if served {
		r.Log.Info("child now serves pod metrics", "tenant", tenant)
	}
	return served
}

// visibilityOf is all, some or none of the running programs with a use figure; empty when none is running.
func visibilityOf(obs []PodObs) (string, int) {
	with := 0
	for _, o := range obs {
		if o.HasUsed {
			with++
		}
	}
	switch {
	case len(obs) == 0:
		return "", 0
	case with == 0:
		return visibleNone, 0
	case with == len(obs):
		return visibleAll, with
	}
	return visibleSome, with
}

// noteUse keeps what a snapshot showed of use: how many of the child's running programs had a figure (own), and what the figures add
// to the requests of everything counted for the child (billed on requests only, used the same with the figures).
func (r *Reader) noteUse(st *childState, tenant string, own, billed, used []PodObs) {
	v, with := visibilityOf(own)
	var cpu, mem, cutCPU, cutMem float64
	for _, o := range used {
		cpu += o.CPU
		mem += o.MemGiB
		cutCPU += o.CutCPU
		cutMem += o.CutMemGiB
	}
	if cutCPU > 0 || cutMem > 0 {
		r.Log.Info("use above a container's limit or the ceiling is not counted", "tenant", tenant, "cpuCores", cutCPU, "memoryGiB", cutMem)
	}
	for _, o := range billed {
		cpu -= o.CPU
		mem -= o.MemGiB
	}
	st.mu.Lock()
	was := st.visibility
	st.visibility, st.aboveCPU, st.aboveMem, st.cutCPU, st.cutMem = v, cpu, mem, cutCPU, cutMem
	st.mu.Unlock()
	if v != was && v != "" {
		r.Log.Info("use figures of the running programs", "tenant", tenant, "visible", v, "withFigure", with, "running", len(own))
	}
	if v == visibleSome || v == visibleNone {
		r.Log.Info(FiguresMissingMarker+": a running program has no use figure and is counted on its requests", "tenant", tenant, "visible", v, "withFigure", with, "running", len(own))
	}
	r.setVisibility()
}

func (r *Reader) setVisibility() {
	if r.Cfg.UseFigures == UseOff {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	n := map[string]int{visibleAll: 0, visibleSome: 0, visibleNone: 0}
	above, cut := map[string][2]float64{}, map[string][2]float64{}
	for _, st := range r.states {
		st.mu.Lock()
		if st.visibility != "" {
			n[st.visibility]++
			a := above[st.child.Tenant]
			above[st.child.Tenant] = [2]float64{a[0] + st.aboveCPU, a[1] + st.aboveMem}
			c := cut[st.child.Tenant]
			cut[st.child.Tenant] = [2]float64{c[0] + st.cutCPU, c[1] + st.cutMem}
		}
		st.mu.Unlock()
	}
	r.Metrics.setVisible(n)
	r.Metrics.setAbove(above, cut)
}
