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

// noteVisibility keeps the state of a child, logs a change of it, and publishes the count of children per state.
func (r *Reader) noteVisibility(st *childState, tenant string, obs []PodObs) {
	v, with := visibilityOf(obs)
	st.mu.Lock()
	was := st.visibility
	st.visibility = v
	st.mu.Unlock()
	if v != was && v != "" {
		r.Log.Info("use figures of the running programs", "tenant", tenant, "visible", v, "withFigure", with, "running", len(obs))
	}
	r.setVisibility()
}

func (r *Reader) setVisibility() {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := map[string]int{visibleAll: 0, visibleSome: 0, visibleNone: 0}
	for _, st := range r.states {
		st.mu.Lock()
		if st.visibility != "" {
			n[st.visibility]++
		}
		st.mu.Unlock()
	}
	r.Metrics.setVisible(n)
}
