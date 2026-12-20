// Package lease makes one process at a time the sampler of a feed.
//
// The sandbox meter and the child reader sample gauges "now": a window nobody sampled is a gap for ever. A rollout therefore runs the
// new pod beside the old one, and a coordination.k8s.io Lease decides which of them samples. The standby waits; the holder samples,
// and when it is asked to stop it stops sampling, hands over what it sampled (Hold returns), and only then releases the lease, so the
// standby takes over within one retry period. What each holder sampled is its own piece of the windows it touched (see
// childreader.Accumulator.NotBefore): disjoint from the other holder's by construction.
package lease

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
)

// Defaults of the election timings.
const (
	DefaultLeaseDuration = 15 * time.Second
	DefaultRenewDeadline = 10 * time.Second
	DefaultRetryPeriod   = 2 * time.Second
)

// Elector elects one holder of the Lease Namespace/Name among the processes that run it.
type Elector struct {
	Client    coordinationv1.LeasesGetter
	Namespace string
	Name      string
	// Identity is unique per process (the pod name).
	Identity string
	Log      logr.Logger
	// LeaseDuration, RenewDeadline and RetryPeriod default to the Default* values.
	LeaseDuration, RenewDeadline, RetryPeriod time.Duration
	// Now is the clock (tests).
	Now func() time.Time
}

// Hold runs while this process holds the lease. ctx ends when the process is asked to stop or the lease is lost. since is the instant
// the lease was acquired: the first instant this holder may account for. handover is how long the feed went unheld: from the
// previous holder's release to since (zero when there was none to observe). Hold must return only when everything it sampled is
// handed over; the lease is released after it returns, and not before.
type Hold func(ctx context.Context, since time.Time, handover time.Duration, epoch uint32)

func (e *Elector) now() time.Time {
	if e.Now != nil {
		return e.Now()
	}
	return time.Now()
}

// Run takes part in the election until ctx ends. It calls hold each time it becomes the holder (a holder that loses the lease, and
// stops sampling, goes back to waiting). When ctx ends, a standby just returns; a holder's ctx ends, hold returns, then the lease is
// released and Run returns.
func (e *Elector) Run(ctx context.Context, hold Hold) error {
	lock := &spyLock{Interface: &resourcelock.LeaseLock{
		LeaseMeta:  metaOf(e.Namespace, e.Name),
		Client:     e.Client,
		LockConfig: resourcelock.ResourceLockConfig{Identity: e.Identity},
	}}
	for ctx.Err() == nil {
		// The election runs on its own context: cancelling ctx must not release the lease before hold has handed over.
		electCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
		var leading, started atomic.Bool
		held := make(chan struct{})
		unwatch := context.AfterFunc(ctx, func() {
			if !leading.Load() {
				stop() // a standby has nothing to hand over
			}
		})
		le, err := leaderelection.NewLeaderElector(leaderelection.LeaderElectionConfig{
			Lock:            lock,
			ReleaseOnCancel: true,
			LeaseDuration:   or(e.LeaseDuration, DefaultLeaseDuration),
			RenewDeadline:   or(e.RenewDeadline, DefaultRenewDeadline),
			RetryPeriod:     or(e.RetryPeriod, DefaultRetryPeriod),
			Name:            e.Name,
			Callbacks: leaderelection.LeaderCallbacks{
				OnStartedLeading: func(lctx context.Context) {
					started.Store(true)
					defer close(held)
					leading.Store(true)
					since := e.now()
					var handover time.Duration
					if r := lock.releasedAt(); !r.IsZero() && since.After(r) {
						handover = since.Sub(r)
					}
					epoch := lock.epochOf(e.Identity)
					e.Log.Info("lease acquired: this process samples", "lease", e.Name, "identity", e.Identity, "since", since, "handover", handover.String(), "epoch", epoch)
					holdCtx, cancel := context.WithCancel(ctx)
					defer cancel()
					defer context.AfterFunc(lctx, cancel)() // lease lost
					hold(holdCtx, since, handover, epoch)
					e.Log.Info("sampling handed over: releasing the lease", "lease", e.Name, "identity", e.Identity, "leaseLost", lctx.Err() != nil)
					stop() // now the lease is released
				},
				OnStoppedLeading: func() { leading.Store(false) },
				OnNewLeader: func(id string) {
					if id != e.Identity {
						e.Log.Info("standby: another process samples", "lease", e.Name, "holder", id)
					}
				},
			},
		})
		if err != nil {
			unwatch()
			stop()
			return err
		}
		le.Run(electCtx)
		unwatch()
		stop()
		if started.Load() {
			<-held // a holder that lost the lease finishes handing over before this process stands by again
		}
	}
	return nil
}

func or(d, def time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return def
}

// spyLock remembers when the previous holder released the lease (a record with no holder), to measure the handover.
type spyLock struct {
	resourcelock.Interface
	mu          sync.Mutex
	released    time.Time
	holder      string
	transitions int
}

func (l *spyLock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	rec, raw, err := l.Interface.Get(ctx)
	if err == nil && rec != nil && rec.HolderIdentity == "" && !rec.RenewTime.IsZero() {
		l.mu.Lock()
		l.released = rec.RenewTime.Time
		l.mu.Unlock()
	}
	return rec, raw, err
}

// Create and Update see every record this process writes. The one that made it the holder carries the Lease's leaseTransitions as client-go
// computed it (0 for a Lease it created, the previous count + 1 for one it took over), and renewals repeat it.
func (l *spyLock) Create(ctx context.Context, rec resourcelock.LeaderElectionRecord) error {
	err := l.Interface.Create(ctx, rec)
	if err == nil {
		l.wrote(rec)
	}
	return err
}

func (l *spyLock) Update(ctx context.Context, rec resourcelock.LeaderElectionRecord) error {
	err := l.Interface.Update(ctx, rec)
	if err == nil {
		l.wrote(rec)
	}
	return err
}

func (l *spyLock) wrote(rec resourcelock.LeaderElectionRecord) {
	if rec.HolderIdentity == "" {
		return // a release
	}
	l.mu.Lock()
	l.holder, l.transitions = rec.HolderIdentity, rec.LeaderTransitions
	l.mu.Unlock()
}

// epochOf is the leaseTransitions of the record this process last wrote as the holder: the epoch of its tenure.
func (l *spyLock) epochOf(identity string) uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.holder != identity || l.transitions < 0 {
		return 0
	}
	if l.transitions > math.MaxUint32 {
		// 4 billion handovers of one Lease: unreachable, but never wrap around to a LOWER epoch (it would be fenced out as older).
		return math.MaxUint32
	}
	return uint32(l.transitions)
}

func (l *spyLock) releasedAt() time.Time {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.released
}
