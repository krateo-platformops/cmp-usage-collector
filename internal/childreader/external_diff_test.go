package childreader

import (
	"testing"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/showback"
)

func openRow(start, rev time.Time, class string) showback.ResourceRevision {
	return showback.ResourceRevision{Tenant: "alice", CompositionID: "c1", ResourceID: "r1", Metric: "storage.gib", Type: showback.TypeManagedResource,
		Quantity: 1, Unit: "gib", StartedAt: start, RevisionStart: rev, Attributes: map[string]string{"class": class}}
}

// A changed row starts at now, and never at or before the open revision's start, also when the clock stepped back or the open revision
// starts in the future: the ledger key holds revision_start but not the class, so a reused start would overwrite the open revision.
func TestDiffLedger_ChangedRowNeverReusesTheOpenRevisionStart(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 30, 0, 0, time.UTC)
	cases := []struct {
		name string
		open time.Time
		want time.Time
	}{
		{"normal", now.Add(-time.Hour), now},
		{"same instant", now, now.Add(time.Millisecond)},
		{"clock stepped back", now.Add(5 * time.Minute), now.Add(5*time.Minute + time.Millisecond)},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			o := openRow(now.Add(-2*time.Hour), c.open, "ssd")
			d := desired{rev: openRow(now.Add(-2*time.Hour), time.Time{}, "hdd")}
			out := diffLedger([]desired{d}, []showback.ResourceRevision{o}, now, 5*time.Minute)
			if len(out) != 1 {
				t.Fatalf("revisions: %+v", out)
			}
			if !out[0].RevisionStart.Equal(c.want) {
				t.Errorf("revision_start %v, want %v", out[0].RevisionStart, c.want)
			}
			if out[0].RevisionStart.Equal(o.RevisionStart) || out[0].RevisionStart.Before(o.RevisionStart) {
				t.Errorf("revision_start %v reuses or precedes the open one %v", out[0].RevisionStart, o.RevisionStart)
			}
			if out[0].Attributes["class"] != "hdd" || !out[0].StartedAt.Equal(o.StartedAt) {
				t.Errorf("content %+v", out[0])
			}
		})
	}
}

// An unchanged open row posts nothing, whatever its start.
func TestDiffLedger_UnchangedOpenRowPostsNothing(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 30, 0, 0, time.UTC)
	o := openRow(now.Add(-time.Hour), now.Add(5*time.Minute), "ssd")
	d := desired{rev: openRow(now.Add(-time.Hour), time.Time{}, "ssd")}
	if out := diffLedger([]desired{d}, []showback.ResourceRevision{o}, now, 5*time.Minute); len(out) != 0 {
		t.Errorf("posted %+v", out)
	}
}
