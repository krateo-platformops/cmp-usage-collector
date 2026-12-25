package childreader

import (
	"context"

	corev1 "k8s.io/api/core/v1"
)

// RequestDefaults are the requests the parent cluster gives, through the LimitRange of the namespace a child's pods run in, to a
// container that states none. The parent writes them into ITS copy of the pod only: inside the child nothing states them, so without
// them such a container counts as nothing although the room is kept for it.
//
// It is Kubernetes' own rule, taken over and nothing more: a container of type Container whose resources.requests has no entry for a
// resource gets the namespace's defaultRequest for that resource (a LimitRange that sets only a default limit has its defaultRequest
// set to it by the API's defaulting, so the stored object already says so). A request written as 0 is a stated request. Init
// containers are not counted at all (as without this switch). A min, a max or a ratio in the LimitRange never raises a request and is
// not read.
type RequestDefaults struct {
	CPU, MemGiB    float64
	HasCPU, HasMem bool
	// Several: more than one LimitRange of the namespace sets the same resource. The figure is then the lowest of them, and can be
	// lower than what the parent reserved; with one LimitRange per namespace it is exact.
	Several bool
}

// Any reports whether there is anything to apply.
func (d RequestDefaults) Any() bool { return d.HasCPU || d.HasMem }

// DefaultsFromLimitRanges reads the container defaultRequest of the LimitRanges of one namespace. When several LimitRanges set the
// same resource the lowest value is taken: the apiserver applies one of them and not always the same one (measured against a real
// apiserver, internal/childreader/kindcheck_test.go: two pods created one after the other in one namespace got different ones), so the lowest is the figure
// that was reserved whichever applied.
func DefaultsFromLimitRanges(lrs []corev1.LimitRange) RequestDefaults {
	var d RequestDefaults
	nCPU, nMem := 0, 0
	for _, lr := range lrs {
		for _, it := range lr.Spec.Limits {
			if it.Type != corev1.LimitTypeContainer {
				continue
			}
			if _, ok := it.DefaultRequest[corev1.ResourceCPU]; ok {
				nCPU++
			}
			if _, ok := it.DefaultRequest[corev1.ResourceMemory]; ok {
				nMem++
			}
			if q, ok := it.DefaultRequest[corev1.ResourceCPU]; ok {
				if v := q.AsApproximateFloat64(); !d.HasCPU || v < d.CPU {
					d.CPU, d.HasCPU = v, true
				}
			}
			if q, ok := it.DefaultRequest[corev1.ResourceMemory]; ok {
				if v := q.AsApproximateFloat64() / (1 << 30); !d.HasMem || v < d.MemGiB {
					d.MemGiB, d.HasMem = v, true
				}
			}
		}
	}
	d.Several = nCPU > 1 || nMem > 1
	return d
}

// effectiveRequests is the sum, over the regular containers of a pod, of the request of each container with the defaults applied
// where it states none, and whether any default was used. A container with a limit and no request has the limit as its request (the
// API's own defaulting, which the child's API server has already done; kept here so the rule does not depend on it).
func effectiveRequests(p *corev1.Pod, d RequestDefaults) (cpu, mem float64, filled bool) {
	for _, c := range p.Spec.Containers {
		if q, ok := c.Resources.Requests[corev1.ResourceCPU]; ok {
			cpu += q.AsApproximateFloat64()
		} else if q, ok := c.Resources.Limits[corev1.ResourceCPU]; ok {
			cpu += q.AsApproximateFloat64()
		} else if d.HasCPU {
			cpu += d.CPU
			filled = true
		}
		if q, ok := c.Resources.Requests[corev1.ResourceMemory]; ok {
			mem += float64(q.Value()) / (1 << 30)
		} else if q, ok := c.Resources.Limits[corev1.ResourceMemory]; ok {
			mem += float64(q.Value()) / (1 << 30)
		} else if d.HasMem {
			mem += d.MemGiB
			filled = true
		}
	}
	return cpu, mem, filled
}

// requestDefaultsState is what the reader keeps per child: the defaults that apply now, and a newer read that applies from the next
// window on (a changed LimitRange never changes a window that is already being accumulated).
type requestDefaultsState struct {
	active     RequestDefaults
	known      bool // active holds a read answer (possibly "no LimitRange": nothing to apply)
	next       *RequestDefaults
	nextWin    int64 // unix start of the window in which next was read
	unreadable bool  // the last read failed or was refused
}

// defaultsFor returns the defaults to use for a sample whose coverage starts at t (see Accumulator.CoverStart).
func (s *requestDefaultsState) defaultsFor(t int64, win int64) RequestDefaults {
	if s.next != nil && t/win*win > s.nextWin {
		s.active, s.known, s.next = *s.next, true, nil
	}
	return s.active
}

// refuse records a read that was refused or failed. Before any answer the child counts as "known, nothing to apply": it is sampled
// from now on without defaults, and the first good read then acts from the next window like any other change, never inside the
// window being accumulated (two figures for one window).
func (s *requestDefaultsState) refuse() {
	s.unreadable = true
	if !s.known {
		s.active, s.known = RequestDefaults{}, true
	}
}

// adopt records a successful read made at t: the first read applies at once, a later one from the next window.
func (s *requestDefaultsState) adopt(d RequestDefaults, t int64, win int64) {
	s.unreadable = false
	if !s.known {
		s.active, s.known, s.next = d, true, nil
		return
	}
	if d == s.active {
		s.next = nil
		return
	}
	if s.next != nil && *s.next == d {
		return // the same answer again: it keeps the window in which it was first read
	}
	s.next, s.nextWin = &d, t/win*win
}

// LimitRangeReader is what the reader needs from the parent for the defaults: one namespace's defaults (nothing there is an answer,
// a refused or failed read is an error).
type LimitRangeReader interface {
	LimitRangeDefaults(ctx context.Context, namespace string) (RequestDefaults, error)
}
