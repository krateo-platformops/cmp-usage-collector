package collector

import (
	"context"
	"encoding/json"
	"fmt"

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
