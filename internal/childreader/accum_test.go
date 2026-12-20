package childreader

import (
	"math"
	"testing"
	"time"
)

var t0 = time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

func near(a, b float64) bool { return math.Abs(a-b) < 1e-9 }

func rowOf(c Closed, comp, metric string) (Row, bool) {
	for _, r := range c.Rows {
		if r.Bucket.CompositionID == comp && r.Metric == metric {
			return r, true
		}
	}
	return Row{}, false
}

func TestAccumulatorTimeWeightsAFullWindow(t *testing.T) {
	a := NewAccumulator(5*time.Minute, time.Minute)
	b := Bucket{CompositionID: "c1", Blueprint: "bp"}
	pod := PodObs{Bucket: b, Start: t0.Add(-time.Hour), CPU: 0.5, MemGiB: 2, HasUsed: true}
	for i := 1; i <= 6; i++ {
		a.Add(t0.Add(time.Duration(i)*time.Minute), []PodObs{pod}, nil, Totals{CPU: 0.5, MemGiB: 2})
	}
	got, gaps := a.Take(t0.Add(6*time.Minute+40*time.Second), 30*time.Second, 10*time.Minute)
	if gaps != 0 || len(got) != 1 {
		t.Fatalf("closed=%d gaps=%d", len(got), gaps)
	}
	c := got[0]
	if !c.Start.Equal(t0) || !c.End.Equal(t0.Add(5*time.Minute)) {
		t.Fatalf("window %v-%v", c.Start, c.End)
	}
	if r, ok := rowOf(c, "c1", MetricCPU); !ok || !near(r.Quantity, 0.5) || r.Basis != BasisMax {
		t.Errorf("cpu %+v", r)
	}
	if r, ok := rowOf(c, "c1", MetricMemory); !ok || !near(r.Quantity, 2) {
		t.Errorf("mem %+v", r)
	}
	if !near(c.Observed[MetricCPU], 0.5) || !near(c.Observed[MetricMemory], 2) {
		t.Errorf("observed %+v", c.Observed)
	}
}

func TestAccumulatorPodSeenForPartOfTheWindowContributesThatPart(t *testing.T) {
	a := NewAccumulator(5*time.Minute, time.Minute)
	b := Bucket{CompositionID: "c1", Blueprint: "bp"}
	// The pod starts at 10:02: it is billed 3 of the 5 minutes, at its level.
	pod := PodObs{Bucket: b, Start: t0.Add(2 * time.Minute), CPU: 1, MemGiB: 1}
	for i := 1; i <= 6; i++ {
		a.Add(t0.Add(time.Duration(i)*time.Minute), []PodObs{pod}, nil, Totals{CPU: 1, MemGiB: 1})
	}
	got, _ := a.Take(t0.Add(7*time.Minute), 30*time.Second, 10*time.Minute)
	if len(got) != 1 {
		t.Fatal("no window")
	}
	if r, _ := rowOf(got[0], "c1", MetricCPU); !near(r.Quantity, 3.0/5) || r.Basis != BasisRequests {
		t.Errorf("cpu %+v", r)
	}
}

func TestAccumulatorNeverInventsAGap(t *testing.T) {
	a := NewAccumulator(5*time.Minute, time.Minute)
	b := Bucket{CompositionID: "c1", Blueprint: "bp"}
	pod := PodObs{Bucket: b, Start: t0.Add(-time.Hour), CPU: 1, MemGiB: 1}
	a.Add(t0.Add(1*time.Minute), []PodObs{pod}, nil, Totals{CPU: 1})
	// Nobody sampled 10:01 - 10:11: the next sample is far beyond twice the poll, so it covers
	// one poll only and the span in between stays empty.
	a.Add(t0.Add(11*time.Minute), []PodObs{pod}, nil, Totals{CPU: 1})
	a.Add(t0.Add(16*time.Minute), nil, nil, Totals{})
	got, gaps := a.Take(t0.Add(16*time.Minute+time.Second), 30*time.Second, 10*time.Minute)
	if gaps != 0 || len(got) != 2 {
		t.Fatalf("closed=%d gaps=%d", len(got), gaps)
	}
	// 10:00-10:05 holds the first sample only (1 minute of 5), 10:05-10:10 holds nothing and is
	// not produced at all.
	if !got[0].Start.Equal(t0) || !near(got[0].Rows[0].Quantity, 1.0/5) {
		t.Errorf("first window %+v", got[0])
	}
	if !got[1].Start.Equal(t0.Add(10*time.Minute)) || !near(got[1].Rows[0].Quantity, 1.0/5) {
		t.Errorf("last window %+v", got[1])
	}
}

func TestAccumulatorWindowWithoutASampleAfterItsEndWaitsThenIsAGap(t *testing.T) {
	a := NewAccumulator(5*time.Minute, time.Minute)
	pod := PodObs{Bucket: Bucket{CompositionID: "c1", Blueprint: "bp"}, CPU: 1, MemGiB: 1}
	for i := 1; i <= 4; i++ {
		a.Add(t0.Add(time.Duration(i)*time.Minute), []PodObs{pod}, nil, Totals{})
	}
	// The child went dark after 10:04.
	if got, gaps := a.Take(t0.Add(8*time.Minute), 30*time.Second, 10*time.Minute); len(got) != 0 || gaps != 0 {
		t.Fatalf("written or dropped too early: %d %d", len(got), gaps)
	}
	if got, gaps := a.Take(t0.Add(16*time.Minute), 30*time.Second, 10*time.Minute); len(got) != 0 || gaps != 1 {
		t.Fatalf("closed=%d gaps=%d", len(got), gaps)
	}
}

func TestAccumulatorBasisIsRequestsWhenAnyPodLacksMetrics(t *testing.T) {
	a := NewAccumulator(5*time.Minute, time.Minute)
	b := Bucket{CompositionID: "c1", Blueprint: "bp"}
	for i := 1; i <= 6; i++ {
		a.Add(t0.Add(time.Duration(i)*time.Minute), []PodObs{
			{Bucket: b, CPU: 1, MemGiB: 1, HasUsed: true},
			{Bucket: b, CPU: 1, MemGiB: 1, HasUsed: false},
		}, nil, Totals{})
	}
	got, _ := a.Take(t0.Add(7*time.Minute), 30*time.Second, 10*time.Minute)
	if r, _ := rowOf(got[0], "c1", MetricCPU); r.Basis != BasisRequests || !near(r.Quantity, 2) {
		t.Errorf("%+v", r)
	}
}

func TestAccumulatorPVCRowCarriesItsClass(t *testing.T) {
	a := NewAccumulator(5*time.Minute, time.Minute)
	b := Bucket{CompositionID: "c1", Blueprint: "bp"}
	for i := 1; i <= 6; i++ {
		a.Add(t0.Add(time.Duration(i)*time.Minute), nil, []PVCObs{{Bucket: b, Class: "fast", GiB: 10, Start: t0.Add(-time.Hour)}}, Totals{PVCGiB: 10})
	}
	got, _ := a.Take(t0.Add(7*time.Minute), 30*time.Second, 10*time.Minute)
	var found bool
	for _, r := range got[0].Rows {
		if r.Metric == MetricPVC && r.Class == "fast" && near(r.Quantity, 10) {
			found = true
		}
	}
	if !found || !near(got[0].Observed[MetricPVC], 10) {
		t.Errorf("%+v", got[0])
	}
}

func TestAccumulatorMaxGapKeepsAJitteredScheduleContinuous(t *testing.T) {
	// Polls every 5 s but spaced 10.4 s apart by the scheduler's tick: continuous when MaxGap says so.
	b := Bucket{CompositionID: "c1", Blueprint: "bp"}
	pod := PodObs{Bucket: b, Start: t0.Add(-time.Hour), CPU: 1, MemGiB: 1}
	run := func(maxGap time.Duration) float64 {
		a := NewAccumulator(time.Minute, 5*time.Second)
		a.MaxGap = maxGap
		for at := t0.Add(time.Second); at.Before(t0.Add(100 * time.Second)); at = at.Add(10400 * time.Millisecond) {
			a.Add(at, []PodObs{pod}, nil, Totals{})
		}
		got, _ := a.Take(t0.Add(100*time.Second), 20*time.Second, 10*time.Minute)
		for _, c := range got {
			if c.Start.Equal(t0) {
				return c.Rows[0].Quantity
			}
		}
		t.Fatal("no window")
		return 0
	}
	if q := run(30 * time.Second); q < 0.95 {
		t.Errorf("with MaxGap 30s the window is %v, want about 1", q)
	}
	if q := run(0); q > 0.7 {
		t.Errorf("with the default MaxGap (2 x poll = 10 s) 10.4 s spacing is not continuous: %v", q)
	}
}

func TestDrainReturnsTheOpenWindowOnce(t *testing.T) {
	a := NewAccumulator(5*time.Minute, 30*time.Second)
	t0 := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	b := Bucket{Blueprint: "bp", Scope: "s"}
	for ts := t0.Add(30 * time.Second); !ts.After(t0.Add(3 * time.Minute)); ts = ts.Add(30 * time.Second) {
		a.Add(ts, []PodObs{{Bucket: b, CPU: 1, MemGiB: 2}}, nil, Totals{})
	}
	if got, _ := a.Take(t0.Add(3*time.Minute), 30*time.Second, 10*time.Minute); len(got) != 0 {
		t.Fatalf("Take closed an open window: %d", len(got))
	}
	d := a.Drain()
	if len(d) != 1 || !d[0].Start.Equal(t0) {
		t.Fatalf("%+v", d)
	}
	for _, r := range d[0].Rows {
		if r.Metric == MetricCPU && (r.Quantity < 0.59 || r.Quantity > 0.61) {
			t.Errorf("cpu %v, want 1 core x 3/5 of the window", r.Quantity)
		}
	}
	if again := a.Drain(); len(again) != 0 {
		t.Fatalf("drained twice: %d", len(again))
	}
}
