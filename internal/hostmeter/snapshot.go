package hostmeter

import (
	"sort"
	"time"

	corev1 "k8s.io/api/core/v1"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// ctrSnap is one started container of a host pod: where it is billed and what it asked for.
type ctrSnap struct {
	name       string
	blueprint  string
	cpuReq     float64 // cores
	memReq     float64 // bytes
	start, end time.Time
}

// podSnap is the last observation of a pod. It outlives the pod object, so a pod deleted
// before its window closes is still billed for the time it was seen running.
type podSnap struct {
	ns, tenant string
	ctrs       []ctrSnap
	lastSeen   time.Time
	gone       bool
}

// verdict is what the join decides for one container.
type verdict struct {
	blueprint string
	skip      bool   // metered elsewhere (adapter) or not by this meter
	reason    string // why: counted
	digest    string // the image digest, set only when the index holds nothing for it (reason not_indexed)
}

// classify decides the blueprint of one container. The only input read from the pod is the
// host kubelet's imageID, and the syncer-written managed-by label to tell a synced child pod
// from the host-side control plane.
//
// The global index decides first. Only when it holds nothing at all for the digest (no platform,
// adapter, granted, ungranted or shared entry) is this tenant's own claim table consulted, so a
// tenant claim can never move a digest anyone else owns.
func (r *Runner) classify(pod *corev1.Pod, tenant, imageID string, ix *blueprintindex.Index, gr *Grants) verdict {
	if _, synced := pod.Labels[ManagedByLabel]; !synced {
		return verdict{blueprint: BlueprintPlatform}
	}
	digest, ok := blueprintindex.ParseImageID(imageID)
	if !ok {
		return verdict{blueprint: BlueprintUnattributed, reason: "no_digest"}
	}
	all := ix.Lookup(digest)
	if len(all) == 0 {
		all = r.claimed(tenant, digest, ix)
	}
	// Entitlement: a blueprint counts only if rolled out to this tenant. The platform entry and
	// adapter-metered blueprints are not tenant-granted products and are never filtered.
	var bps []string
	for _, b := range all {
		if b == r.Cfg.PlatformBlueprint || ix.Mode(b) != blueprintindex.ModeHost || gr.Granted(b, tenant) {
			bps = append(bps, b)
		}
	}
	if len(bps) == 0 && len(all) > 0 {
		return verdict{blueprint: BlueprintUnattributed, reason: "not_entitled"}
	}
	switch len(bps) {
	case 0:
		return verdict{blueprint: BlueprintUnattributed, reason: "not_indexed", digest: digest}
	case 1:
		if bps[0] == r.Cfg.PlatformBlueprint {
			return verdict{blueprint: BlueprintPlatform}
		}
		if ix.Mode(bps[0]) != blueprintindex.ModeHost {
			return verdict{skip: true, reason: "adapter"}
		}
		return verdict{blueprint: bps[0]}
	default:
		// One digest in several blueprints proves none of them.
		return verdict{blueprint: BlueprintUnattributed, reason: "shared"}
	}
}

// claimed is the blueprints this tenant claims for a digest the global index does not know.
// Claims are written only for host-metered blueprints; one that is not host-metered in the
// index now is dropped here as well.
func (r *Runner) claimed(tenant, digest string, ix *blueprintindex.Index) []string {
	var out []string
	for _, b := range r.claims.Lookup(tenant, digest) {
		if b == r.Cfg.PlatformBlueprint || ix.Mode(b) != blueprintindex.ModeHost {
			continue
		}
		out = append(out, b)
	}
	return out
}

// snapshotPod records the pod's started containers (init and regular), each attributed on its
// own so a pod mixing two blueprints' images is split, not mislabelled. It returns the snapshot
// and the per-container verdicts by container name.
func (r *Runner) snapshotPod(pod *corev1.Pod, tenant string, ix *blueprintindex.Index, gr *Grants, sbx map[string]verdict, now time.Time) (*podSnap, map[string]verdict) {
	s := &podSnap{ns: pod.Namespace, tenant: tenant, lastSeen: now}
	verdicts := map[string]verdict{}
	add := func(specs []corev1.Container, statuses []corev1.ContainerStatus) {
		st := map[string]corev1.ContainerStatus{}
		for _, cs := range statuses {
			st[cs.Name] = cs
		}
		for _, c := range specs {
			cs, ok := st[c.Name]
			if !ok {
				continue
			}
			var start, end time.Time
			switch {
			case cs.State.Running != nil:
				start = cs.State.Running.StartedAt.Time
			case cs.State.Terminated != nil && !cs.State.Terminated.StartedAt.IsZero():
				start, end = cs.State.Terminated.StartedAt.Time, cs.State.Terminated.FinishedAt.Time
				if end.Before(start) {
					end = start
				}
			default:
				continue
			}
			if start.IsZero() {
				continue
			}
			v, isRun := sbx[pod.Namespace]
			if !isRun {
				v = r.classify(pod, tenant, cs.ImageID, ix, gr)
			}
			verdicts[c.Name] = v
			if v.skip {
				r.Metrics.skipped(v.reason)
				continue
			}
			if v.reason != "" {
				r.Metrics.fallback(v.reason)
			}
			s.ctrs = append(s.ctrs, ctrSnap{
				name: c.Name, blueprint: v.blueprint,
				cpuReq: c.Resources.Requests.Cpu().AsApproximateFloat64(),
				memReq: float64(c.Resources.Requests.Memory().Value()),
				start:  start, end: end,
			})
		}
	}
	add(pod.Spec.InitContainers, pod.Status.InitContainerStatuses)
	add(pod.Spec.Containers, pod.Status.ContainerStatuses)
	return s, verdicts
}

// overlap is the seconds of [start,end) inside [ws,we); a zero end is still running.
func overlap(start, end, ws, we time.Time) float64 {
	if end.IsZero() || end.After(we) {
		end = we
	}
	if start.Before(ws) {
		start = ws
	}
	if !end.After(start) {
		return 0
	}
	return end.Sub(start).Seconds()
}

type interval struct{ a, b time.Time }

// unionSeconds is the length of the union of the intervals clipped to [ws,we).
func unionSeconds(iv []interval, ws, we time.Time) float64 {
	var clipped []interval
	for _, i := range iv {
		a, b := i.a, i.b
		if b.IsZero() || b.After(we) {
			b = we
		}
		if a.Before(ws) {
			a = ws
		}
		if b.After(a) {
			clipped = append(clipped, interval{a, b})
		}
	}
	sort.Slice(clipped, func(i, j int) bool { return clipped[i].a.Before(clipped[j].a) })
	var total float64
	var cur interval
	for i, c := range clipped {
		if i == 0 || c.a.After(cur.b) {
			if i > 0 {
				total += cur.b.Sub(cur.a).Seconds()
			}
			cur = c
			continue
		}
		if c.b.After(cur.b) {
			cur.b = c.b
		}
	}
	if len(clipped) > 0 {
		total += cur.b.Sub(cur.a).Seconds()
	}
	return total
}
