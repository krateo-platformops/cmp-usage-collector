package lease

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/go-logr/logr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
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
			_ = elector(cs, id).Run(ctx, func(hctx context.Context, since time.Time, handover time.Duration) {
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
		_ = elector(cs, "a").Run(ctxA, func(h context.Context, _ time.Time, _ time.Duration) { ev.add("a"); <-h.Done() })
	}()
	waitFor(t, "a", func() bool { return ev.has("a") })
	ctxB, stopB := context.WithCancel(context.Background())
	doneB := make(chan struct{})
	go func() {
		defer close(doneB)
		_ = elector(cs, "b").Run(ctxB, func(context.Context, time.Time, time.Duration) { ev.add("b") })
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
		_ = elector(cs, "a").Run(ctxA, func(h context.Context, _ time.Time, _ time.Duration) { close(first); <-h.Done() })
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
		_ = elector(cs, "b").Run(ctxB, func(h context.Context, since time.Time, handover time.Duration) {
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
