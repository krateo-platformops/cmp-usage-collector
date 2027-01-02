package collector

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/go-logr/logr"

	"github.com/krateo-platformops/cmp-usage-collector/internal/store"
)

// DecodeForTest shows stored windows as JSON.
func DecodeForTest(data []byte) string {
	w, err := decodeState(data)
	if err != nil {
		return err.Error()
	}
	b, _ := json.Marshal(w)
	return string(b)
}

// EncodeForTest is the stored form of a JSON state.
func EncodeForTest(s string) []byte {
	w := &windowState{}
	if err := json.Unmarshal([]byte(s), w); err != nil {
		panic(err)
	}
	b, _, err := encodeState(w)
	if err != nil {
		panic(err)
	}
	return b
}

type memWindows struct{ data []byte }

func (m *memWindows) LoadWindows(context.Context, store.Key) ([]byte, string, error) {
	return m.data, "1", nil
}
func (m *memWindows) SaveWindows(_ context.Context, _ store.Key, d []byte, _ string) (string, error) {
	m.data = d
	return "2", nil
}

// OverflowForTest is how many of n held parts have no room, and how many of the rest saveState would still drop.
func OverflowForTest(n int) (out, lost int) {
	w := &windowState{}
	for i := 0; i < n; i++ {
		w.Held = append(w.Held, heldPart{Window: int64(1_700_000_000 + i/30*300), Project: fmt.Sprintf("%032x", (i%30)*7919*104729),
			Service: "volume", Quantities: []float64{float64(i*7919%100000) / 7}})
	}
	out, err := overflow(w)
	if err != nil {
		panic(err)
	}
	w.Held = w.Held[out:]
	c := &Collector{Windows: &memWindows{}, Metrics: NewMetrics(nil), Log: logr.Discard()}
	st := &InstallState{loop: &loopState{win: w}}
	c.saveState(context.Background(), store.Key{}, st, logr.Discard())
	return out, st.loop.lost
}

// SetMaxStoredForTest changes the room for stored windows and returns the way back.
func SetMaxStoredForTest(n int) func() {
	old := maxStored
	maxStored = n
	return func() { maxStored = old }
}

// StoredSpare is the room kept free next to the held parts.
const StoredSpare = storedSpare

// TrimForTest stores n held parts and returns what is left, what was given up and the stored size.
func TrimForTest(n int) (left, lost, size int) {
	m := &memWindows{}
	c := &Collector{Windows: m, Metrics: NewMetrics(nil), Log: logr.Discard()}
	st := &InstallState{loop: &loopState{win: &windowState{}}}
	for i := 0; i < n; i++ {
		st.loop.win.Held = append(st.loop.win.Held, heldPart{Window: int64(1_700_000_000 + i/30*300), Project: fmt.Sprintf("%032x", (i%30)*7919*104729),
			Service: "volume", Quantities: []float64{float64(i*7919%100000) / 7}})
	}
	c.saveState(context.Background(), store.Key{}, st, logr.Discard())
	return len(st.loop.win.Held), st.loop.lost, len(m.data)
}

// SlotsInUse are the billing loop's slots that are taken, normal and slow.
func SlotsInUse(c *Collector) (normal, slow int) { return len(c.pools().normal), len(c.pools().slow) }

// NewRun is the run of new lanes with n normal slots.
func NewRun(n int) func(context.Context, string, time.Duration, func(context.Context)) bool {
	return newLanes(n).run
}

// DispatchSamples and DispatchHealth start one round of their loop. They wait for nothing; what they return waits for all that was started.
func DispatchSamples(ctx context.Context, c *Collector, minute time.Time) (wait func()) {
	c.dispatchSamples(ctx, minute)
	return c.samplesLanes().running.Wait
}

func DispatchHealth(ctx context.Context, c *Collector) (wait func()) {
	c.dispatchHealth(ctx)
	return c.healthLanes().running.Wait
}
