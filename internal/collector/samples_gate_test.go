package collector_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/krateo-platformops/cmp-usage-collector/internal/capwait"
	"github.com/krateo-platformops/cmp-usage-collector/internal/collector"
)

type notYet struct{}

func (notYet) Error() string { return "usageSamples is not announced" }

func quick(announced *atomic.Bool, asks *atomic.Int32) capwait.Waiter {
	return capwait.Waiter{
		Name: "usageSamples",
		Check: func(context.Context) error {
			asks.Add(1)
			if announced.Load() {
				return nil
			}
			return notYet{}
		},
		Definite:   func(err error) bool { var n notYet; return errors.As(err, &n) },
		UnknownFor: time.Second, Log: logr.Discard(),
		Sleep: func(ctx context.Context, _ time.Duration) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(20 * time.Millisecond):
				return nil
			}
		},
	}
}

// Against a showback that does not announce usageSamples yet, the sample loop posts nothing, the readiness check fails and the gauge is 1; the
// moment it is announced the loop posts and the pod is ready. The usage loop is not involved: nothing here waits for it or holds it.
func TestSampleLoopWaitsForTheCapabilityThenPosts(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Tick(context.Background()) // bootstraps the reader, as in production
	r.col.Cfg.Samples = &collector.SamplesConfig{Interval: time.Second, Concurrency: 2}

	var announced atomic.Bool
	var asks atomic.Int32
	gauge := prometheus.NewGauge(prometheus.GaugeOpts{Name: "w"})
	gate := &collector.SamplesGate{Waiter: quick(&announced, &asks), Gauge: gauge}
	loop := r.col.SamplesRunnable()
	loop.Gate = gate

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	gateDone, loopDone := make(chan error, 1), make(chan error, 1)
	go func() { gateDone <- gate.Start(ctx) }()
	go func() { loopDone <- loop.Start(ctx) }()

	// Longer than the loop's tick (1s): without the gate it would have posted by now.
	time.Sleep(2500 * time.Millisecond)
	if got := r.sb.sampleLines(); len(got) != 0 {
		t.Fatalf("posted %d samples while showback did not announce usageSamples:\n%v", len(got), got)
	}
	if gate.Ready(nil) == nil {
		t.Fatal("ready while waiting")
	}
	if testutil.ToFloat64(gauge) != 1 || asks.Load() < 3 {
		t.Fatalf("gauge %v, asks %d: not waiting, or not asking again", testutil.ToFloat64(gauge), asks.Load())
	}

	announced.Store(true)
	deadline := time.Now().Add(10 * time.Second)
	for len(r.sb.sampleLines()) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no sample posted after showback announced usageSamples")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if err := gate.Ready(nil); err != nil || testutil.ToFloat64(gauge) != 0 {
		t.Fatalf("after announcement: ready %v, gauge %v", err, testutil.ToFloat64(gauge))
	}
	cancel()
	for _, c := range []chan error{gateDone, loopDone} {
		select {
		case err := <-c:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("did not stop")
		}
	}
}

func TestSampleLoopStopsCleanlyWhileGated(t *testing.T) {
	r := newRig(t, collector.CapacityTenant, nil)
	r.col.Cfg.Samples = &collector.SamplesConfig{Interval: time.Second, Concurrency: 2}
	var announced atomic.Bool
	var asks atomic.Int32
	gate := &collector.SamplesGate{Waiter: quick(&announced, &asks)}
	loop := r.col.SamplesRunnable()
	loop.Gate = gate
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 2)
	go func() { done <- gate.Start(ctx) }()
	go func() { done <- loop.Start(ctx) }()
	time.Sleep(200 * time.Millisecond)
	cancel()
	for i := 0; i < 2; i++ {
		select {
		case err := <-done:
			if err != nil {
				t.Fatal(err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("did not stop on cancel while waiting")
		}
	}
	if gate.Ready(nil) == nil || len(r.sb.sampleLines()) != 0 {
		t.Fatal("ready or posted after a stop that never saw the capability")
	}
}
