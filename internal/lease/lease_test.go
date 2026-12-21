package lease

import (
	"context"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	coordinationv1 "k8s.io/api/coordination/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	kubefake "k8s.io/client-go/kubernetes/fake"
	ktesting "k8s.io/client-go/testing"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

type events struct {
	mu sync.Mutex
	l  []string
}

func (e *events) add(s string) { e.mu.Lock(); e.l = append(e.l, s); e.mu.Unlock() }
func (e *events) all() []string {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]string(nil), e.l...)
}
func (e *events) has(s string) bool {
	for _, x := range e.all() {
		if x == s {
			return true
		}
	}
	return false
}

func waitFor(t *testing.T, what string, f func() bool) {
	t.Helper()
	for i := 0; i < 400; i++ {
		if f() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s; events %v", what, nil)
}

func elector(cs *kubefake.Clientset, id string) *Elector {
	return &Elector{Client: cs.CoordinationV1(), Namespace: "ns", Name: "meter", Identity: id, Log: logr.Discard(),
		LeaseDuration: time.Second, RenewDeadline: 500 * time.Millisecond, RetryPeriod: 50 * time.Millisecond}
}

func holder(t *testing.T, cs *kubefake.Clientset) string {
	t.Helper()
	l, err := cs.CoordinationV1().Leases("ns").Get(context.Background(), "meter", metav1.GetOptions{})
	if err != nil || l.Spec.HolderIdentity == nil {
		return ""
	}
	return *l.Spec.HolderIdentity
}

// Only the holder samples; on stop the holder hands over first and releases after, and the standby takes over at once.
func TestOnlyTheHolderSamplesAndHandsOverBeforeReleasing(t *testing.T) {
	cs := kubefake.NewSimpleClientset()
	ev := &events{}
	run := func(id string) (cancel func(), done chan struct{}) {
		ctx, c := context.WithCancel(context.Background())
		done = make(chan struct{})
		go func() {
			defer close(done)
			_ = elector(cs, id).Run(ctx, func(hctx context.Context, since time.Time, handover time.Duration, _ *showback.Tenure) {
				ev.add(id + ":sampling")
				<-hctx.Done() // SIGTERM
				// The hand-over (the flush) happens here, while the lease is still this process's.
				ev.add(id + ":flush holder=" + holder(t, cs))
				time.Sleep(100 * time.Millisecond)
				ev.add(id + ":flushed")
			})
		}()
		return c, done
	}
	stopA, doneA := run("a")
	waitFor(t, "a to sample", func() bool { return ev.has("a:sampling") })
	stopB, doneB := run("b")
	time.Sleep(600 * time.Millisecond) // well past b's retry period: a standby does not sample
	if ev.has("b:sampling") {
		t.Fatalf("the standby sampled while a held the lease: %v", ev.all())
	}
	stopA()
	waitFor(t, "b to take over", func() bool { return ev.has("b:sampling") })
	<-doneA
	got := ev.all()
	want := []string{"a:sampling", "a:flush holder=a", "a:flushed", "b:sampling"}
	if len(got) != len(want) {
		t.Fatalf("events %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("events %v, want %v: the lease must be released after the flush and before the next sample", got, want)
		}
	}
	stopB()
	<-doneB
	if h := holder(t, cs); h != "" {
		t.Errorf("the lease is still held by %q after both stopped", h)
	}
}

// A standby that is stopped returns without ever sampling, and does not hold up the rollout.
func TestStandbyStopsWithoutSampling(t *testing.T) {
	cs := kubefake.NewSimpleClientset()
	ev := &events{}
	ctxA, stopA := context.WithCancel(context.Background())
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		_ = elector(cs, "a").Run(ctxA, func(h context.Context, _ time.Time, _ time.Duration, _ *showback.Tenure) { ev.add("a"); <-h.Done() })
	}()
	waitFor(t, "a", func() bool { return ev.has("a") })
	ctxB, stopB := context.WithCancel(context.Background())
	doneB := make(chan struct{})
	go func() {
		defer close(doneB)
		_ = elector(cs, "b").Run(ctxB, func(context.Context, time.Time, time.Duration, *showback.Tenure) { ev.add("b") })
	}()
	time.Sleep(200 * time.Millisecond)
	stopB()
	select {
	case <-doneB:
	case <-time.After(2 * time.Second):
		t.Fatal("a stopped standby did not return")
	}
	if ev.has("b") {
		t.Error("the standby sampled")
	}
	stopA()
	<-doneA
}

// The next holder learns when the feed went unheld: the span between the release and its acquisition.
func TestHandoverSpanIsReported(t *testing.T) {
	cs := kubefake.NewSimpleClientset()
	first := make(chan struct{})
	ctxA, stopA := context.WithCancel(context.Background())
	go func() {
		_ = elector(cs, "a").Run(ctxA, func(h context.Context, _ time.Time, _ time.Duration, _ *showback.Tenure) { close(first); <-h.Done() })
	}()
	<-first
	type got struct {
		since    time.Time
		handover time.Duration
	}
	res := make(chan got, 1)
	ctxB, stopB := context.WithCancel(context.Background())
	defer stopB()
	go func() {
		_ = elector(cs, "b").Run(ctxB, func(h context.Context, since time.Time, handover time.Duration, _ *showback.Tenure) {
			res <- got{since, handover}
			<-h.Done()
		})
	}()
	time.Sleep(150 * time.Millisecond)
	stopA()
	select {
	case g := <-res:
		if g.handover < 0 || g.handover > 2*time.Second {
			t.Errorf("handover %v", g.handover)
		}
		if g.since.IsZero() {
			t.Error("no acquisition instant")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("b never took over")
	}
}

// fakeWithCreation is a fake clientset whose Leases get a creation timestamp (the fake does not set one), as the apiserver does.
func fakeWithCreation(at func() time.Time) *kubefake.Clientset {
	cs := kubefake.NewSimpleClientset()
	cs.PrependReactor("create", "leases", func(a ktesting.Action) (bool, runtime.Object, error) {
		l := a.(ktesting.CreateAction).GetObject().(*coordinationv1.Lease)
		l.CreationTimestamp = metav1.NewTime(at())
		return false, l, nil
	})
	return cs
}

// The tenure is the Lease's identity, creation time and leaseTransitions as client-go wrote it when this process became the holder: epoch 0 for
// the first holder of a new Lease, one more at every change of holder, the same for every renewal within a tenure, strictly increasing across holders.
func TestTenureIsTheLeaseAndItsTransitionsAtAcquisition(t *testing.T) {
	created := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	cs := fakeWithCreation(func() time.Time { return created })
	var tenures []*showback.Tenure
	var mu sync.Mutex
	acquire := func(id string) (stop func()) {
		got := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = elector(cs, id).Run(ctx, func(h context.Context, _ time.Time, _ time.Duration, tn *showback.Tenure) {
				mu.Lock()
				tenures = append(tenures, tn)
				mu.Unlock()
				close(got)
				<-h.Done()
			})
		}()
		<-got
		return func() { cancel(); <-done }
	}
	stopA := acquire("a")
	time.Sleep(300 * time.Millisecond) // renewals: the count must not move within a tenure
	l, _ := cs.CoordinationV1().Leases("ns").Get(context.Background(), "meter", metav1.GetOptions{})
	if l.Spec.LeaseTransitions == nil || *l.Spec.LeaseTransitions != 0 {
		t.Fatalf("leaseTransitions after the first acquisition and renewals: %v", l.Spec.LeaseTransitions)
	}
	stopA()
	stopB := acquire("b")
	stopB()
	stopA2 := acquire("a") // the same identity again (a restarted pod keeps no memory): still a new tenure
	stopA2()
	mu.Lock()
	defer mu.Unlock()
	if len(tenures) != 3 || tenures[0] == nil || tenures[1] == nil || tenures[2] == nil {
		t.Fatalf("tenures %v", tenures)
	}
	if e0, e1, e2 := tenures[0].Epoch, tenures[1].Epoch, tenures[2].Epoch; e0 != 0 || e1 <= e0 || e2 <= e1 {
		t.Fatalf("epochs %d %d %d: want strictly increasing from 0", e0, e1, e2)
	}
	for _, tn := range tenures {
		if tn.Lease != "ns/meter" || tn.LeaseAt != uint32(created.Unix()) {
			t.Errorf("tenure %+v: want lease ns/meter created %d", tn, created.Unix())
		}
	}
	l, _ = cs.CoordinationV1().Leases("ns").Get(context.Background(), "meter", metav1.GetOptions{})
	if l.Spec.LeaseTransitions == nil || uint32(*l.Spec.LeaseTransitions) != tenures[2].Epoch {
		t.Errorf("the last epoch %d is not the Lease's leaseTransitions %v", tenures[2].Epoch, l.Spec.LeaseTransitions)
	}
}

// A Lease that is deleted and created again restarts its count at 0; the creation time that comes with the epoch is what keeps the new
// holder ahead of a frozen holder from before: (creation, epoch) of the new tenure is greater than the old one's although its epoch is lower.
func TestARecreatedLeaseOrdersAfterTheOne(t *testing.T) {
	var now atomic.Int64
	now.Store(time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC).Unix())
	cs := fakeWithCreation(func() time.Time { return time.Unix(now.Load(), 0) })
	run := func(id string, n int) *showback.Tenure {
		var tn *showback.Tenure
		got := make(chan struct{})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			defer close(done)
			_ = elector(cs, id).Run(ctx, func(h context.Context, _ time.Time, _ time.Duration, t *showback.Tenure) {
				tn = t
				close(got)
				<-h.Done()
			})
		}()
		<-got
		cancel()
		<-done
		return tn
	}
	run("x", 0)
	old := run("y", 1) // epoch 1 of the first Lease
	if err := cs.CoordinationV1().Leases("ns").Delete(context.Background(), "meter", metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	now.Add(3600)
	fresh := run("z", 0) // the Lease again: epoch 0
	if old == nil || fresh == nil {
		t.Fatalf("tenures %v %v", old, fresh)
	}
	if fresh.Epoch >= old.Epoch {
		t.Fatalf("test setup: the recreated Lease should restart low (%d vs %d)", fresh.Epoch, old.Epoch)
	}
	if !(fresh.LeaseAt > old.LeaseAt) {
		t.Errorf("the recreated Lease must carry a later creation time: %d vs %d", fresh.LeaseAt, old.LeaseAt)
	}
}

// With no holder recorded as this process, or a count out of range, there is no epoch: never 0, which would rank below every other holder.
func TestNoEpochWhenThisProcessIsNotTheRecordedHolder(t *testing.T) {
	l := &spyLock{holder: "someone-else", transitions: 5}
	if e, ok := l.epochOf("me"); ok {
		t.Errorf("an epoch %d for a holder that is not this process", e)
	}
	l = &spyLock{holder: "me", transitions: -1}
	if _, ok := l.epochOf("me"); ok {
		t.Error("an epoch for a negative count")
	}
	l = &spyLock{holder: "me", transitions: math.MaxUint32 + 1}
	if _, ok := l.epochOf("me"); ok {
		t.Error("an epoch for a count that does not fit")
	}
	l = &spyLock{holder: "me", transitions: 7}
	if e, ok := l.epochOf("me"); !ok || e != 7 {
		t.Errorf("epoch %d %v", e, ok)
	}
	// A Lease whose creation time cannot be read gives no tenure at all.
	cs := kubefake.NewSimpleClientset() // the fake sets no creation timestamp
	var logged []string
	var lmu sync.Mutex
	var noTenure atomic.Int32
	got := make(chan *showback.Tenure, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		el := elector(cs, "a")
		el.Log = funcr.NewJSON(func(s string) { lmu.Lock(); logged = append(logged, s); lmu.Unlock() }, funcr.Options{})
		el.NoTenure = func() { noTenure.Add(1) }
		_ = el.Run(ctx, func(h context.Context, _ time.Time, _ time.Duration, tn *showback.Tenure) { got <- tn; <-h.Done() })
	}()
	if tn := <-got; tn != nil {
		t.Errorf("a tenure without a Lease creation time: %+v", tn)
	}
	cancel()
	<-done
	// Visible, not a line among the Info ones: an Error-level log naming the consequence, and the counter.
	if noTenure.Load() != 1 {
		t.Errorf("NoTenure called %d times, want 1", noTenure.Load())
	}
	lmu.Lock()
	defer lmu.Unlock()
	found := false
	for _, l := range logged {
		if strings.Contains(l, `"error":"no lease tenure"`) && strings.Contains(l, "NOT fenced") {
			found = true
		}
	}
	if !found {
		t.Errorf("no error-level log that says billing is not fenced: %v", logged)
	}
}
