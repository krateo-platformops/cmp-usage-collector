package capwait

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr"
	"github.com/go-logr/logr/funcr"
	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// fakeShowback announces usageSamples only from the Nth GET /v1/capabilities on, and counts what else it is asked.
type fakeShowback struct {
	srv   *httptest.Server
	asks  atomic.Int32
	other atomic.Int32 // any request that is not GET /v1/capabilities (a post)
	after int32
	code  int // 0 = 200
}

func newFake(t *testing.T, after int32) *fakeShowback {
	f := &fakeShowback{after: after}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/capabilities" {
			f.other.Add(1)
			w.WriteHeader(http.StatusAccepted)
			return
		}
		n := f.asks.Add(1)
		if f.code != 0 {
			w.WriteHeader(f.code)
			return
		}
		_, _ = w.Write([]byte(`{"usagePieces":true,"usageSamples":` + map[bool]string{true: "true", false: "false"}[n > f.after] + `}`))
	}))
	t.Cleanup(f.srv.Close)
	return f
}

type logs struct {
	mu    sync.Mutex
	lines []string
}

func (l *logs) logger() logr.Logger {
	return funcr.New(func(prefix, args string) {
		l.mu.Lock()
		defer l.mu.Unlock()
		l.lines = append(l.lines, args)
	}, funcr.Options{})
}

func (l *logs) count(sub string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, s := range l.lines {
		if strings.Contains(s, sub) {
			n++
		}
	}
	return n
}

func samplesWaiter(f *fakeShowback, l *logs, states *[]bool, slept *[]time.Duration) *Waiter {
	c := &showback.Client{BaseURL: f.srv.URL, HTTP: f.srv.Client()}
	return &Waiter{
		Name: "usageSamples", Check: c.CheckUsageSamples,
		Definite:   func(err error) bool { var b *showback.SamplesBelowFloorError; return errors.As(err, &b) },
		UnknownFor: 30 * time.Second, Log: l.logger(),
		State: func(v bool) { *states = append(*states, v) },
		Sleep: func(ctx context.Context, d time.Duration) error {
			*slept = append(*slept, d)
			return ctx.Err()
		},
	}
}

func TestWaitsUntilTheCapabilityIsAnnouncedAndPostsNothingMeanwhile(t *testing.T) {
	f := newFake(t, 4) // announced from the 5th ask
	var l logs
	var states []bool
	var slept []time.Duration
	w := samplesWaiter(f, &l, &states, &slept)

	if err := w.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := f.asks.Load(); got != 5 {
		t.Fatalf("asked %d times, want 5 (4 refusals, then the announcement)", got)
	}
	if f.other.Load() != 0 {
		t.Fatalf("%d requests other than the capability question: nothing may be posted while waiting", f.other.Load())
	}
	if len(states) != 2 || !states[0] || states[1] {
		t.Fatalf("waiting state %v, want [true false]: not ready while waiting, ready after", states)
	}
	if n := l.count("staying up"); n != 1 {
		t.Fatalf("%d 'staying up' lines for 4 attempts, want exactly 1", n)
	}
	if n := l.count("going on"); n != 1 {
		t.Fatalf("%d 'going on' lines, want exactly 1", n)
	}
	if l.count("cannot verify") != 0 {
		t.Fatal("a definite answer must not be logged as an unverifiable one")
	}
}

func TestBackoffIsBoundedAndJittered(t *testing.T) {
	f := newFake(t, 40)
	var l logs
	var states []bool
	var slept []time.Duration
	w := samplesWaiter(f, &l, &states, &slept)
	if err := w.Wait(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(slept) != 40 {
		t.Fatalf("%d pauses, want 40", len(slept))
	}
	cap := DefaultBackoff().Cap
	distinct := map[time.Duration]bool{}
	for _, d := range slept {
		if d <= 0 || d > time.Duration(float64(cap)*1.3)+time.Millisecond {
			t.Fatalf("pause %s outside (0, cap+jitter]", d)
		}
		distinct[d] = true
	}
	if slept[0] > 3*time.Second || slept[len(slept)-1] < 20*time.Second {
		t.Fatalf("pauses do not grow from ~2s to the cap: first %s last %s", slept[0], slept[len(slept)-1])
	}
	if len(distinct) < 20 {
		t.Fatalf("only %d distinct pauses in 40: no jitter", len(distinct))
	}
}

func TestStopsCleanlyWhenTheContextEndsWhileWaiting(t *testing.T) {
	f := newFake(t, 1<<20) // never announced
	var l logs
	var states []bool
	ctx, cancel := context.WithCancel(context.Background())
	var slept []time.Duration
	w := samplesWaiter(f, &l, &states, &slept)
	w.Sleep = func(ctx context.Context, d time.Duration) error {
		slept = append(slept, d)
		if len(slept) < 3 {
			return nil
		}
		cancel()
		return pause(ctx, time.Hour) // returns as soon as the context ends
	}
	done := make(chan error, 1)
	go func() { done <- w.Wait(ctx) }()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("got %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Wait did not return after the context ended")
	}
	if f.other.Load() != 0 {
		t.Fatal("posted while waiting")
	}
}

func TestAnAnswerThatIsNotDefiniteIsBoundedNotAnEndlessWait(t *testing.T) {
	for name, tc := range map[string]struct {
		code  int
		token string
		url   string
	}{
		"auth refusal":  {code: http.StatusUnauthorized},
		"server error":  {code: http.StatusInternalServerError},
		"missing token": {token: "/nonexistent/showback-token"},
		"malformed url": {url: "http://[::1"},
		"unreachable":   {url: "http://127.0.0.1:1"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFake(t, 0)
			f.code = tc.code
			url := f.srv.URL
			if tc.url != "" {
				url = tc.url
			}
			c := &showback.Client{BaseURL: url, HTTP: f.srv.Client(), TokenFile: tc.token}
			var l logs
			var states []bool
			clock := time.Unix(0, 0)
			w := &Waiter{
				Name: "usageSamples", Check: c.CheckUsageSamples,
				Definite:   func(err error) bool { var b *showback.SamplesBelowFloorError; return errors.As(err, &b) },
				UnknownFor: 30 * time.Second, Log: l.logger(),
				State: func(v bool) { states = append(states, v) },
				Now:   func() time.Time { return clock },
				Sleep: func(ctx context.Context, d time.Duration) error { clock = clock.Add(d); return nil },
			}
			if err := w.Wait(context.Background()); err != nil {
				t.Fatal(err)
			}
			if l.count("cannot verify") != 1 {
				t.Fatalf("not logged loudly once as an error: %v", l.lines)
			}
			if len(states) != 0 {
				t.Fatalf("a configuration or availability error must not be shown as waiting for the capability: %v", states)
			}
			if clock.Sub(time.Unix(0, 0)) > 45*time.Second {
				t.Fatalf("retried for %s, want about the 30s bound", clock.Sub(time.Unix(0, 0)))
			}
		})
	}
}

func TestANotFoundIsDefiniteAndWaited(t *testing.T) {
	f := newFake(t, 0)
	f.code = http.StatusNotFound // a showback that predates /v1/capabilities
	var l logs
	var states []bool
	var slept []time.Duration
	w := samplesWaiter(f, &l, &states, &slept)
	ctx, cancel := context.WithCancel(context.Background())
	w.Sleep = func(ctx context.Context, d time.Duration) error {
		slept = append(slept, d)
		if len(slept) == 3 {
			f.code = 0 // it was upgraded meanwhile
		}
		return nil
	}
	defer cancel()
	if err := w.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if len(slept) != 3 {
		t.Fatalf("%d pauses, want the 3 answered 404", len(slept))
	}
	if l.count("staying up") != 1 || l.count("going on") != 1 {
		t.Fatalf("lines: %v", l.lines)
	}
}
