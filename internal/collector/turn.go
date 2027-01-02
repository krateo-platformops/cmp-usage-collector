package collector

import (
	"context"
	"fmt"
	"strings"

	"github.com/go-logr/logr"
	coordinationv1 "k8s.io/api/coordination/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/uuid"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Who measured since (docs/design.md, "Windows filled afterwards").
//
// The last measurement of a part is a beginning of a gap only if nobody measured after it. A release that does not know the stored
// windows leaves them as they are, so its time would look like an outage. But whoever collects holds the Lease, and Kubernetes counts
// its holders: with every new one leaseTransitions grows by one. So each process writes its own number next to what it remembers, and
// trusts what is stored only if it was written by itself or by the holder right before it.

// Turn is a process's time as the holder of the Lease: the Lease's UID and the number of holders before this one.
type Turn struct {
	Lease string `json:"lease"`
	N     int64  `json:"n"`
}

// follows: nobody held the Lease between the one who wrote before (nil: not said) and t.
func (t Turn) follows(before *Turn) bool {
	return before != nil && before.Lease == t.Lease && (before.N == t.N || before.N+1 == t.N)
}

// LeaseTurn reads the turn of the process that runs in this pod from the Lease it holds.
func LeaseTurn(r client.Reader, namespace, name, pod string) func(context.Context) (Turn, error) {
	return func(ctx context.Context) (Turn, error) {
		var l coordinationv1.Lease
		if err := r.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, &l); err != nil {
			return Turn{}, fmt.Errorf("read the lease %s/%s: %w", namespace, name, err)
		}
		if h := l.Spec.HolderIdentity; h == nil || !strings.HasPrefix(*h, pod+"_") {
			return Turn{}, fmt.Errorf("the lease %s/%s is not held by this process", namespace, name)
		}
		if l.UID == "" || l.Spec.LeaseTransitions == nil {
			return Turn{}, fmt.Errorf("the lease %s/%s does not count its holders", namespace, name)
		}
		return Turn{Lease: string(l.UID), N: int64(*l.Spec.LeaseTransitions)}, nil
	}
}

// turn is this process's turn. It does not change while the process lives: who loses the Lease ends. Without leader election nothing
// says who else collects, so it is one that follows nobody.
func (c *Collector) turn(ctx context.Context) (Turn, error) {
	c.turnMu.Lock()
	defer c.turnMu.Unlock()
	if c.myTurn != nil {
		return *c.myTurn, nil
	}
	t := Turn{Lease: "process/" + string(uuid.NewUUID())}
	if c.Turn != nil {
		var err error
		if t, err = c.Turn(ctx); err != nil {
			return Turn{}, err
		}
	}
	c.myTurn = &t
	return t, nil
}

// trust forgets what w remembers of measurements if somebody else may have measured since. What waits to be sent stays: it was measured.
// The windows since then are counted as unknown: nobody here can say whether they have figures.
func (c *Collector) trust(st *InstallState, w *windowState, mine Turn, log logr.Logger) {
	if !mine.follows(w.Turn) && (w.Listed != 0 || len(w.Gaps) > 0 || len(w.Ended) > 0) {
		ws, _ := Window(c.now(), c.Cfg.Interval)
		n := 0
		for _, p := range w.Seen {
			n += max(0, int((ws.Unix()-p.Window)/c.step())-1)
		}
		for _, g := range w.Gaps {
			n += int((g.To - g.From) / c.step())
		}
		c.Metrics.Filled.WithLabelValues(st.Tenant, st.HostNamespace, st.VCluster, filledUnknown).Add(float64(n))
		log.Info("another process or release may have measured since the last measurement remembered here; windows from before this start are not filled",
			"remembered", iso(w.Listed), "windows", n)
		w.Seen, w.Listed, w.ListedAt, w.Gaps, w.Ended = nil, 0, 0, nil, nil
	}
	w.Turn = &mine
}
