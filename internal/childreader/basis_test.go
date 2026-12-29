package childreader

import (
	"testing"
	"time"
)

// What a compute row says about use, per the pods that contributed to its window.
func TestRowBasisByPodsWithAFigure(t *testing.T) {
	with := PodObs{CPU: 1, MemGiB: 1, HasUsed: true, ByUse: true}
	without := PodObs{CPU: 1, MemGiB: 1, ByUse: true}
	plain := PodObs{CPU: 1, MemGiB: 1}
	for _, c := range []struct {
		name string
		// pods of the first and of the later samples
		first, later []PodObs
		want         string
	}{
		{"billed by use, all had a figure", []PodObs{with, with}, []PodObs{with, with}, BasisMax},
		{"billed by use, a part had a figure", []PodObs{with, without}, []PodObs{with, without}, BasisSome},
		{"billed by use, a figure was missing in one sample", []PodObs{without}, []PodObs{with}, BasisSome},
		{"billed by use, no figure at all", []PodObs{without, without}, []PodObs{without, without}, BasisNone},
		{"use not billed", []PodObs{plain, plain}, []PodObs{plain, plain}, BasisRequests},
	} {
		t.Run(c.name, func(t *testing.T) {
			a := NewAccumulator(5*time.Minute, time.Minute)
			b := Bucket{CompositionID: "c1", Blueprint: "bp"}
			for i := 1; i <= 6; i++ {
				pods := c.later
				if i == 1 {
					pods = c.first
				}
				obs := make([]PodObs, len(pods))
				for j, p := range pods {
					p.Bucket = b
					obs[j] = p
				}
				a.Add(t0.Add(time.Duration(i)*time.Minute), obs, nil)
			}
			got, _ := a.Take(t0.Add(7*time.Minute), 30*time.Second, 10*time.Minute)
			for _, m := range []string{MetricCPU, MetricMemory} {
				if r, _ := rowOf(got[0], "c1", m); r.Basis != c.want {
					t.Errorf("%s: basis %q, want %q", m, r.Basis, c.want)
				}
			}
		})
	}
}

func TestBasisOfRowsMergedIntoOneRecord(t *testing.T) {
	for _, c := range []struct{ a, b, want string }{
		{BasisMax, BasisMax, BasisMax},
		{BasisNone, BasisNone, BasisNone},
		{BasisSome, BasisSome, BasisSome},
		{BasisMax, BasisNone, BasisSome},
		{BasisNone, BasisMax, BasisSome},
		{BasisSome, BasisMax, BasisSome},
		{BasisNone, BasisSome, BasisSome},
		{BasisRequests, BasisRequests, BasisRequests},
		{BasisMax, BasisRequests, BasisRequests},
	} {
		if got := mergeBasis(c.a, c.b); got != c.want {
			t.Errorf("%s + %s = %s, want %s", c.a, c.b, got, c.want)
		}
	}
}
