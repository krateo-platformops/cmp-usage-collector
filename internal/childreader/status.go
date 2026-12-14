package childreader

import (
	"context"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// StatusMinInterval is the least time between two writes of one MeterDefinition's status.
const StatusMinInterval = time.Minute

// meterStatus is what was last written (or tried) for one MeterDefinition.
type meterStatus struct {
	watched, observed int
	written           bool      // watched and observed are what the object holds
	at                time.Time // last attempt
}

// writeMeterStatus publishes, per MeterDefinition, how many children could list its kind in their
// last poll (childrenWatched) and how many objects of that kind they listed (objectsObserved).
// The collector owns these two fields and showback the conditions, so the patch names only them.
// A value is written when it changed, at most once per StatusMinInterval per definition (a
// failed write counts as an attempt). Nothing is written before every child that publishes
// access was polled once: a half-read first cycle would publish a count that is not true.
func (r *Reader) writeMeterStatus(ctx context.Context, now time.Time) {
	if r.Cfg.DryRun {
		return
	}
	r.mu.Lock()
	defs := r.defs
	states := make([]*childState, 0, len(r.states))
	for _, st := range r.states {
		states = append(states, st)
	}
	r.mu.Unlock()

	watched, observed := map[string]int{}, map[string]int{}
	for _, st := range states {
		st.mu.Lock()
		if st.child.Access == nil {
			st.mu.Unlock()
			continue
		}
		if !st.polled {
			st.mu.Unlock()
			return
		}
		for k, n := range st.kindObjs {
			watched[k]++
			observed[k] += n
		}
		st.mu.Unlock()
	}

	live := map[string]bool{}
	for _, d := range defs {
		live[d.Name] = true
		k := d.KindKey()
		r.mu.Lock()
		prev := r.status[d.Name]
		r.mu.Unlock()
		if prev.written && prev.watched == watched[k] && prev.observed == observed[k] {
			continue
		}
		if !prev.at.IsZero() && now.Sub(prev.at) < StatusMinInterval {
			continue
		}
		next := meterStatus{watched: watched[k], observed: observed[k], at: now}
		err := r.Parent.SetMeterStatus(ctx, d.Name, next.watched, next.observed)
		switch {
		case err == nil:
			next.written = true
		case apierrors.IsNotFound(err):
			// deleted since the last read: the next refresh drops it
			next.written = true
		default:
			r.Metrics.postFail("meter_status")
			r.Log.Error(err, "cannot write the MeterDefinition status; retried", "meterDefinition", d.Name)
		}
		r.mu.Lock()
		r.status[d.Name] = next
		r.mu.Unlock()
	}
	r.mu.Lock()
	for name := range r.status {
		if !live[name] {
			delete(r.status, name)
		}
	}
	r.mu.Unlock()
}
