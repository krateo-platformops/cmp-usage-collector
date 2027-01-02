package childreader

import (
	"sort"
	"time"
)

// Metrics and units of the compute feed.
const (
	MetricCPU    = "compute.cpu"
	MetricMemory = "compute.memory"
	MetricPVC    = "storage.pvc"

	UnitCore = "core"
	UnitGiB  = "GiB"
)

// Basis tags: where a row's quantity came from.
const (
	BasisMax      = "max"      // max(requested, used) per pod and sample: pod metrics were read
	BasisRequests = "requests" // requested only: use is not billed (or, for a disk, not measured)
	// Only where use is billed (useFigures "bill") and not every contributing pod had a figure in every sample:
	BasisSome = "some" // part had figures and is billed max(requested, used), the rest what it requests
	BasisNone = "none" // none had a figure: billed by use, counted on the requests
)

// The tag a compute row carries when some container in it had its request from the default of the namespace's LimitRange on the parent
// (requestDefaults on). Absent otherwise.
const (
	TagDefaults           = "krateo.io/request-defaults"
	TagDefaultsLimitRange = "limitrange"
)

// Bucket is the attribution of a quantity: one row per bucket, window and metric.
type Bucket struct {
	// CompositionID is "" for usage no composition owns.
	CompositionID string
	Blueprint     string
	Version       string
	// Registry is "unknown" when the blueprint was found through a fallback, else "".
	Registry string
	// Scope is the resource id of usage no composition owns (default "_unattributed"). A sandbox
	// run uses it for "<namespace>/<blueprint>".
	Scope string
}

// PodObs is one running pod in one sample.
type PodObs struct {
	Bucket Bucket
	// Start is when the pod started (zero: unknown, the whole sample cover counts).
	Start time.Time
	// CPU is cores and MemGiB is GiB: max(requested, used) when HasUsed, else requested.
	CPU, MemGiB float64
	HasUsed     bool
	// ByUse: use is billed for this pod (useFigures "bill"), whether or not it had a figure.
	ByUse bool
	// CutCPU, CutMemGiB: use above a limit or the ceiling, not counted.
	CutCPU, CutMemGiB float64
	// Defaulted: at least one container of the pod stated no request and has the namespace default in CPU or MemGiB.
	Defaulted bool
}

// PVCObs is one Bound PersistentVolumeClaim in one sample.
type PVCObs struct {
	Bucket Bucket
	Class  string
	Start  time.Time
	GiB    float64
}

type pvcKey struct {
	b     Bucket
	class string
}

type bAcc struct {
	cpu, mem  float64 // value x seconds
	allUsed   bool
	anyUsed   bool
	byUse     bool
	defaulted bool
}

type window struct {
	b              map[Bucket]*bAcc
	pvc            map[pvcKey]float64 // GiB x seconds
	totCPU, totMem float64
	totPVC         float64
	covered        float64 // seconds of sample cover inside the window
	sampled        bool
	// tags are the tags of a composition by its id, as the first sample of the window that saw the composition found them: a change
	// acts from the next window on.
	tags map[string]map[string]string
	// first and last are the first and last instants of the window this process covered: the span of its piece.
	first, last time.Time
}

// Row is one closed-window quantity of a bucket.
type Row struct {
	Bucket   Bucket
	Metric   string
	Unit     string
	Class    string // storage class for storage.pvc, else ""
	Quantity float64
	Basis    string
	// Defaulted: some container of the bucket had its request from the namespace default (requestDefaults on).
	Defaulted bool
	// Tags are the tags of the bucket's composition (order tags on), shared between rows: never written to.
	Tags map[string]string
}

// Closed is one closed window, or the piece of it one process sampled.
type Closed struct {
	Start, End time.Time
	// PieceStart and PieceEnd are the span of the window this process covered, inside [Start, End]. A window one process covered from
	// its start to its end is the whole window (Whole): the only piece, the row it always was. When a rollout hands the sampling
	// over, the old and the new holder each close their span of the window and the spans are disjoint. Rows carry the integral over
	// their span divided by the whole window, so the pieces add up to the window.
	PieceStart, PieceEnd time.Time
	Rows                 []Row
	// Observed are the unclassified totals, metric -> quantity.
	Observed map[string]float64
}

// Whole reports whether the closed window is covered from its start to its end by this one piece.
func (c Closed) Whole() bool { return c.PieceStart.Equal(c.Start) && c.PieceEnd.Equal(c.End) }

// Accumulator folds successive samples of ONE tenant's child into 5-minute windows.
//
// Each sample covers the time since the previous sample (or one poll when there is none or the
// gap is longer than twice the poll). A level is held over that cover, clipped to the pod's own
// start, and the window quantity is the time-weighted average over the whole window: a pod seen
// for 4 of 5 minutes contributes 4/5. A span nobody sampled is never filled in: a window with no
// sample at all produces nothing, not a zero row.
type Accumulator struct {
	Interval time.Duration
	// Poll is the nominal period between samples. A sample with no predecessor, or whose
	// predecessor is further back than MaxGap, covers one Poll.
	Poll time.Duration
	// MaxGap is the longest spacing between two samples that still counts as continuous (default
	// twice Poll). The scheduler's jitter and tick make the real spacing longer than Poll, so the
	// reader sets it from them.
	MaxGap time.Duration
	// NotBefore is the first instant this accumulator may cover (zero: no bound). A process that holds the sampling lease sets it to
	// the instant it acquired it: nothing before was this process's to measure (the previous holder covered up to its release), so
	// the pieces of two holders are disjoint by construction.
	NotBefore time.Time
	// Tags are the tags of the child's compositions by id, as the next sample sees them. nil: not known, or not used.
	Tags map[string]map[string]string

	prev time.Time
	wins map[time.Time]*window
	next time.Time // oldest window not yet taken
}

// NewAccumulator returns an accumulator for windows of interval and samples about poll apart.
func NewAccumulator(interval, poll time.Duration) *Accumulator {
	return &Accumulator{Interval: interval, Poll: poll, wins: map[time.Time]*window{}}
}

// WindowOf returns the window [start, start+interval) containing t, UTC, aligned to the epoch.
func WindowOf(t time.Time, interval time.Duration) (time.Time, time.Time) {
	sec := int64(interval / time.Second)
	if sec <= 0 {
		sec = 300
	}
	start := time.Unix(t.Unix()/sec*sec, 0).UTC()
	return start, start.Add(time.Duration(sec) * time.Second)
}

func overlap(a0, a1, w0, w1 time.Time) float64 {
	if a0.Before(w0) {
		a0 = w0
	}
	if a1.After(w1) {
		a1 = w1
	}
	if !a1.After(a0) {
		return 0
	}
	return a1.Sub(a0).Seconds()
}

// CoverStart is the instant from which a sample taken at t would cover: the previous sample when it is continuous with t, otherwise one
// Poll back (the same rule as Add, without the NotBefore bound).
func (a *Accumulator) CoverStart(t time.Time) time.Time {
	maxGap := a.MaxGap
	if maxGap <= 0 {
		maxGap = 2 * a.Poll
	}
	if !a.prev.IsZero() && t.Sub(a.prev) > 0 && t.Sub(a.prev) <= maxGap {
		return a.prev
	}
	return t.Add(-a.Poll)
}

// Add folds one sample taken at t.
func (a *Accumulator) Add(t time.Time, pods []PodObs, pvcs []PVCObs) {
	cover := a.Poll
	maxGap := a.MaxGap
	if maxGap <= 0 {
		maxGap = 2 * a.Poll
	}
	if !a.prev.IsZero() && t.Sub(a.prev) > 0 && t.Sub(a.prev) <= maxGap {
		cover = t.Sub(a.prev)
	}
	a.prev = t
	c0 := t.Add(-cover)
	if !a.NotBefore.IsZero() && c0.Before(a.NotBefore) {
		c0 = a.NotBefore
	}
	if a.next.IsZero() {
		// No backfill: the first window is the one the first sample falls in.
		a.next, _ = WindowOf(c0, a.Interval)
	}
	for ws, _ := WindowOf(c0, a.Interval); ws.Before(t); ws = ws.Add(a.Interval) {
		we := ws.Add(a.Interval)
		ov := overlap(c0, t, ws, we)
		if ov <= 0 {
			continue
		}
		w := a.wins[ws]
		if w == nil {
			w = &window{b: map[Bucket]*bAcc{}, pvc: map[pvcKey]float64{}}
			a.wins[ws] = w
		}
		w.sampled = true
		for id, t := range a.Tags {
			if _, seen := w.tags[id]; !seen {
				if w.tags == nil {
					w.tags = map[string]map[string]string{}
				}
				w.tags[id] = t
			}
		}
		if from := maxTime(c0, ws); w.first.IsZero() || from.Before(w.first) {
			w.first = from
		}
		if to := minTime(t, we); to.After(w.last) {
			w.last = to
		}
		w.covered += ov
		for _, p := range pods {
			s := overlap(maxTime(c0, p.Start), t, ws, we)
			if s <= 0 {
				continue
			}
			b := w.b[p.Bucket]
			if b == nil {
				b = &bAcc{allUsed: true}
				w.b[p.Bucket] = b
			}
			b.cpu += p.CPU * s
			b.mem += p.MemGiB * s
			// The observed total is the sum of the very same contributions, so a pod that
			// starts between two polls is counted from its start on both sides.
			w.totCPU += p.CPU * s
			w.totMem += p.MemGiB * s
			b.allUsed = b.allUsed && p.HasUsed
			b.anyUsed = b.anyUsed || p.HasUsed
			b.byUse = b.byUse || p.ByUse
			b.defaulted = b.defaulted || p.Defaulted
		}
		for _, v := range pvcs {
			s := overlap(maxTime(c0, v.Start), t, ws, we)
			if s <= 0 {
				continue
			}
			w.pvc[pvcKey{v.Bucket, v.Class}] += v.GiB * s
			w.totPVC += v.GiB * s
			if w.b[v.Bucket] == nil {
				w.b[v.Bucket] = &bAcc{allUsed: true}
			}
		}
	}
}

func minTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}

// Take returns, oldest first, every window that is due at now: ended at least grace ago, and a
// sample was taken after it ended (so its last pod states are in). A window that has had no such
// sample for maxLate after its end is dropped and counted in gaps, never written.
func (a *Accumulator) Take(now time.Time, grace, maxLate time.Duration) (out []Closed, gaps int) {
	if a.next.IsZero() {
		return nil, 0
	}
	for ws := a.next; !ws.Add(a.Interval).Add(grace).After(now); ws = a.next {
		we := ws.Add(a.Interval)
		if a.prev.Before(we) {
			if now.After(we.Add(maxLate)) {
				if w := a.wins[ws]; w != nil && w.sampled {
					gaps++
				}
				delete(a.wins, ws)
				a.next = we
				continue
			}
			break
		}
		if w := a.wins[ws]; w != nil && w.sampled {
			out = append(out, a.close(ws, we, w))
		}
		delete(a.wins, ws)
		a.next = we
	}
	return out, gaps
}

// Drain returns, oldest first, every window that has a sample, closed or not, and forgets them.
// It is for the end of the process: the windows it returns are the ones Take would still be
// holding for their grace, and the open one. A window that is partly covered is closed as it
// stands: its quantity is the time-weighted average over the whole window, so the span nobody
// sampled counts for nothing (never a zero row, never an extrapolation).
func (a *Accumulator) Drain() []Closed {
	starts := make([]time.Time, 0, len(a.wins))
	for ws := range a.wins {
		starts = append(starts, ws)
	}
	sort.Slice(starts, func(i, j int) bool { return starts[i].Before(starts[j]) })
	var out []Closed
	for _, ws := range starts {
		if w := a.wins[ws]; w.sampled {
			out = append(out, a.close(ws, ws.Add(a.Interval), w))
		}
		delete(a.wins, ws)
	}
	return out
}

func (a *Accumulator) close(ws, we time.Time, w *window) Closed {
	win := we.Sub(ws).Seconds()
	c := Closed{Start: ws, End: we, PieceStart: w.first, PieceEnd: w.last, Observed: map[string]float64{
		MetricCPU: w.totCPU / win, MetricMemory: w.totMem / win, MetricPVC: w.totPVC / win,
	}}
	for b, v := range w.b {
		if v.cpu > 0 || v.mem > 0 {
			basis := BasisRequests
			switch {
			case v.allUsed:
				basis = BasisMax
			case v.byUse && v.anyUsed:
				basis = BasisSome
			case v.byUse:
				basis = BasisNone
			}
			c.Rows = append(c.Rows,
				Row{Bucket: b, Metric: MetricCPU, Unit: UnitCore, Quantity: v.cpu / win, Basis: basis, Defaulted: v.defaulted},
				Row{Bucket: b, Metric: MetricMemory, Unit: UnitGiB, Quantity: v.mem / win, Basis: basis, Defaulted: v.defaulted})
		}
	}
	for k, v := range w.pvc {
		c.Rows = append(c.Rows, Row{Bucket: k.b, Metric: MetricPVC, Unit: UnitGiB, Class: k.class, Quantity: v / win, Basis: BasisRequests})
	}
	for i := range c.Rows {
		c.Rows[i].Tags = w.tags[c.Rows[i].Bucket.CompositionID]
	}
	sort.Slice(c.Rows, func(i, j int) bool {
		x, y := c.Rows[i], c.Rows[j]
		if x.Bucket.CompositionID != y.Bucket.CompositionID {
			return x.Bucket.CompositionID < y.Bucket.CompositionID
		}
		if x.Metric != y.Metric {
			return x.Metric < y.Metric
		}
		return x.Class < y.Class
	})
	return c
}
