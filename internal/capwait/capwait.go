// Package capwait holds a process at its start until showback announces a capability the process needs.
//
// A showback that does not (yet) announce a capability is not an error of the collector's configuration: it is a rollout in progress
// (both are rolled at once), or samples not yet switched on there. Exiting turned that into a crash loop; Wait keeps the process up
// instead, not ready, and lets it go on as soon as the capability appears.
package capwait

import (
	"context"
	"math"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/util/wait"
)

// DefaultBackoff is the wait between two asks: it grows from 2s by 1.6x with 30% jitter and stops growing at 30s, so a showback that
// becomes ready is noticed within half a minute and a fleet of pods does not ask in step.
func DefaultBackoff() wait.Backoff {
	return wait.Backoff{Duration: 2 * time.Second, Factor: 1.6, Jitter: 0.3, Steps: math.MaxInt32, Cap: 30 * time.Second}
}

// Waiter asks showback until the capability is announced.
type Waiter struct {
	// Name is the capability, as GET /v1/capabilities spells it (usageSamples); it labels the log lines and the metric.
	Name string
	// Check asks showback: nil = announced.
	Check func(ctx context.Context) error
	// Definite reports that showback answered and does NOT announce the capability (older, or the feature is off there). Only this
	// is waited for without end. Any other error means showback could not be asked (or refused the question).
	Definite func(error) bool
	// UnknownFor bounds how long an answer that is not definite (down, migrating, a refusal, an unreadable token file, a malformed URL)
	// is retried before it is logged as an error and the process goes on, as it always did: such an error is a configuration or an
	// availability problem, never something to wait for silently. 0 = do not retry it.
	UnknownFor time.Duration
	Backoff    wait.Backoff
	Log        logr.Logger
	// State is told true when the wait begins and false when it ends (readiness, the metric).
	State func(waiting bool)

	// Now and Sleep are the clock and the pause (tests). Sleep returns early with the context's error.
	Now   func() time.Time
	Sleep func(ctx context.Context, d time.Duration) error
}

// Wait returns nil when the process may go on: the capability is announced, or showback could not be asked for UnknownFor (logged as
// an error). It returns the context's error when stopped while waiting. It logs one line when it starts waiting and one when it
// proceeds, however many asks lie between.
func (w *Waiter) Wait(ctx context.Context) error {
	now, sleep := w.Now, w.Sleep
	if now == nil {
		now = time.Now
	}
	if sleep == nil {
		sleep = pause
	}
	b := w.Backoff
	if b.Duration <= 0 {
		b = DefaultBackoff()
	}
	waiting := false
	var waitStart, unknownSince time.Time
	set := func(v bool) {
		waiting = v
		if w.State != nil {
			w.State(v)
		}
	}
	for {
		err := w.Check(ctx)
		switch {
		case err == nil:
			if waiting {
				w.Log.Info("showback announces the capability; going on", "capability", w.Name, "waited", now().Sub(waitStart).Round(time.Second).String())
				set(false)
			}
			return nil
		case ctx.Err() != nil:
			return ctx.Err()
		case w.Definite != nil && w.Definite(err):
			unknownSince = time.Time{}
			if !waiting {
				waitStart = now()
				set(true)
				w.Log.Info("showback does not announce the capability yet; staying up, not ready, posting nothing, until it does", "capability", w.Name, "reason", err.Error())
			}
		default:
			// Not asked: never ends a wait that began with a definite answer (showback is rolling, a blip proves nothing).
			if !waiting {
				if unknownSince.IsZero() {
					unknownSince = now()
				}
				if now().Sub(unknownSince) >= w.UnknownFor {
					w.Log.Error(err, "cannot verify the showback capability; going on anyway (the first post would be refused and counted, never lost silently)", "capability", w.Name)
					return nil
				}
			}
		}
		if err := sleep(ctx, b.Step()); err != nil {
			return err
		}
	}
}

func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// NewGauge is the waiting state, exported as 0 for the capability from the first scrape: 1 while the process waits for showback to
// announce it. Alert on it staying 1.
func NewGauge(reg prometheus.Registerer, capabilities ...string) *prometheus.GaugeVec {
	g := prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "cmp_usage_collector_waiting_for_showback_capability",
		Help: "1 while the process is up but not ready, waiting for showback to announce the capability (nothing is posted meanwhile).",
	}, []string{"capability"})
	reg.MustRegister(g)
	for _, c := range capabilities {
		g.WithLabelValues(c).Set(0)
	}
	return g
}
