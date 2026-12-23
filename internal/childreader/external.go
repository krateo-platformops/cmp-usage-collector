package childreader

import (
	"math"
	"sort"
	"time"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

// UnitComposition and UnitObject are the units of a composition revision and of the observed
// external count.
const (
	UnitComposition = "composition"
	UnitObject      = "object"
)

// desired is one ledger row the snapshot says should exist. deletedAt is set when the object
// carries a deletionTimestamp: it is being removed and its row ends there.
type desired struct {
	rev       showback.ResourceRevision
	deletedAt *time.Time
}

// externalSnapshot is what the child holds, as ledger rows, plus the observed denominator.
type externalSnapshot struct {
	rows []desired
	// counts is, per metric, the number of ALL objects of every kind a definition of that metric
	// matches (before the blueprint and where filters).
	counts map[string]int
	// extractFailed counts objects that matched but whose quantity could not be read.
	extractFailed int
	units         map[string]string
}

// buildExternal derives the desired ledger rows. objs holds, by KindKey, every object of each
// metered kind. comps are the compositions of the child (plus the parent composition).
func buildExternal(tenant, org string, child Child, comps []unstructured.Unstructured, cinfo map[string]compInfo,
	defs []MeterDefinition, objs map[string][]unstructured.Unstructured, tags map[string]map[string]string) externalSnapshot {
	out := externalSnapshot{counts: map[string]int{}, units: map[string]string{}}

	addComp := func(u *unstructured.Unstructured, ci compInfo) {
		bp, ver := ci.blueprint, ci.version
		if bp == "" {
			bp = BlueprintUnattributed
		}
		d := desired{rev: showback.ResourceRevision{
			Tenant: tenant, Org: org, CompositionID: ci.id, ResourceID: ci.id, Type: showback.TypeComposition,
			Blueprint: bp, BlueprintVersion: ver, Metric: "",
			Attributes: map[string]string{"name": u.GetName(), "namespace": u.GetNamespace(), "kind": u.GetKind()},
			Quantity:   1, Unit: UnitComposition,
			StartedAt: u.GetCreationTimestamp().UTC(),
			Tags:      tags[ci.id],
		}}
		if dt := u.GetDeletionTimestamp(); dt != nil {
			t := dt.UTC()
			d.deletedAt = &t
		}
		out.rows = append(out.rows, d)
	}
	for i := range comps {
		u := &comps[i]
		ci, ok := cinfo[string(u.GetUID())]
		if !ok {
			continue
		}
		addComp(u, ci)
	}

	metricKinds := map[string]map[string]bool{}
	for _, d := range defs {
		if metricKinds[d.Metric] == nil {
			metricKinds[d.Metric] = map[string]bool{}
		}
		metricKinds[d.Metric][d.KindKey()] = true
		out.units[d.Metric] = d.Unit
	}
	for m, kinds := range metricKinds {
		n := 0
		for k := range kinds {
			n += len(objs[k])
		}
		out.counts[m] = n
	}

	have := map[string]bool{}
	for _, d := range defs {
		for i := range objs[d.KindKey()] {
			u := &objs[d.KindKey()][i]
			cid := u.GetLabels()[CompositionIDLabel]
			bp, ver := "", ""
			if ci, ok := cinfo[cid]; ok && cid != "" {
				bp, ver = ci.blueprint, ci.version
			}
			if !d.Matches(u.Object, bp) {
				continue
			}
			q, err := d.Extract(u.Object)
			if err != nil {
				out.extractFailed++
				continue
			}
			class := d.Class(u.Object)
			rbp := bp
			if rbp == "" {
				rbp = BlueprintUnattributed
			}
			row := desired{rev: showback.ResourceRevision{
				Tenant: tenant, Org: org, CompositionID: cid, ResourceID: string(u.GetUID()), Type: showback.TypeManagedResource,
				Blueprint: rbp, BlueprintVersion: ver, Metric: d.Metric, Attributes: d.Attrs(u, class),
				Quantity: q, Unit: d.Unit, StartedAt: u.GetCreationTimestamp().UTC(),
				Tags: tags[cid],
			}}
			if dt := u.GetDeletionTimestamp(); dt != nil {
				t := dt.UTC()
				row.deletedAt = &t
			}
			if have[row.rev.Key()] {
				continue // one object, one metric: the first definition (by name) wins
			}
			have[row.rev.Key()] = true
			out.rows = append(out.rows, row)
		}
	}
	sort.Slice(out.rows, func(i, j int) bool { return out.rows[i].rev.Key() < out.rows[j].rev.Key() })
	return out
}

func sameRevision(a, b showback.ResourceRevision) bool {
	if a.Unit != b.Unit || a.Blueprint != b.Blueprint || a.BlueprintVersion != b.BlueprintVersion ||
		a.CompositionID != b.CompositionID || math.Abs(a.Quantity-b.Quantity) > 1e-9 || len(a.Attributes) != len(b.Attributes) {
		return false
	}
	for k, v := range a.Attributes {
		if bv, ok := b.Attributes[k]; !ok || bv != v {
			return false
		}
	}
	// A tag change alone is a new revision (same quantity and attributes): showback splits the hour at it, and rates both parts the same.
	if len(a.Tags) != len(b.Tags) {
		return false
	}
	for k, v := range a.Tags {
		if bv, ok := b.Tags[k]; !ok || bv != v {
			return false
		}
	}
	return true
}

// diffLedger compares the desired rows with showback's open rows and returns the revisions to
// post. now is the poll time. It must be called only after a complete snapshot: a row absent from
// the snapshot is ended, which is only true when the snapshot saw everything.
//
//   - new object: revision_start = max(creationTimestamp, the 5-minute window floor of now);
//   - changed (quantity, unit, attributes, blueprint): a new revision starting now, and never at or before the open revision's start
//     (max(now, open start + 1 ms));
//   - object with a deletionTimestamp: the same key re-sent with ended_at = deletionTimestamp;
//   - open row the snapshot no longer lists: ended now, ended_estimated.
//
// A listed object that already carries a deletionTimestamp is never opened.
func diffLedger(rows []desired, open []showback.ResourceRevision, now time.Time, window time.Duration) []showback.ResourceRevision {
	openBy := make(map[string]showback.ResourceRevision, len(open))
	for _, o := range open {
		if o.Open() {
			openBy[o.Key()] = o
		}
	}
	floor, _ := WindowOf(now, window)
	var out []showback.ResourceRevision
	seen := map[string]bool{}
	for _, d := range rows {
		k := d.rev.Key()
		seen[k] = true
		o, isOpen := openBy[k]
		switch {
		case d.deletedAt != nil:
			if isOpen {
				end := *d.deletedAt
				if end.Before(o.StartedAt) {
					end = o.StartedAt
				}
				c := o
				c.EndedAt, c.EndedEstimated = &end, false
				out = append(out, c)
			}
		case !isOpen:
			r := d.rev
			r.RevisionStart = r.StartedAt
			if floor.After(r.RevisionStart) {
				r.RevisionStart = floor
			}
			out = append(out, r)
		case !sameRevision(o, d.rev):
			r := d.rev
			r.StartedAt = o.StartedAt
			// A changed row never reuses the open row's revision_start: the ledger key is (tenant, composition, resource, metric,
			// revision_start), so a reused start would overwrite the open revision instead of adding one (the class lives in the
			// attributes, not in the key). If the clock stepped back, start one millisecond after the open revision.
			r.RevisionStart = now.UTC()
			if next := o.RevisionStart.Add(time.Millisecond); r.RevisionStart.Before(next) {
				r.RevisionStart = next
			}
			out = append(out, r)
		}
	}
	keys := make([]string, 0, len(openBy))
	for k := range openBy {
		if !seen[k] {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	for _, k := range keys {
		c := openBy[k]
		end := now.UTC()
		if end.Before(c.StartedAt) {
			end = c.StartedAt
		}
		c.EndedAt, c.EndedEstimated = &end, true
		out = append(out, c)
	}
	return out
}

// ObservedExternal turns the counts into observed rows for the window containing now.
func ObservedExternal(tenant string, counts map[string]int, now time.Time, window time.Duration) []showback.ObservedRow {
	ws, we := WindowOf(now, window)
	names := make([]string, 0, len(counts))
	for m := range counts {
		names = append(names, m)
	}
	sort.Strings(names)
	out := make([]showback.ObservedRow, 0, len(names))
	for _, m := range names {
		out = append(out, showback.ObservedRow{Feed: showback.FeedExternal, Tenant: tenant, Metric: m,
			WindowStart: ws, WindowEnd: we, Quantity: float64(counts[m]), Unit: UnitObject})
	}
	return out
}
