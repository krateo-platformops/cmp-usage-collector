package collector

import (
	"testing"
	"time"
)

// The Event that ends a condition names what is over: whoever reads it may not have seen the first one.
func TestTheEndOfEachConditionNamesWhatIsOver(t *testing.T) {
	w := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	both := map[string]string{
		"UsageSplitAgain":     "Tenant alice: no further usage had to be recorded as a whole. The windows recorded so far: 2026-11-01T10:00:00Z.",
		"UsageGapEnded":       "Tenant alice: usage is measured again. What was said about earlier windows stays true.",
		"UsageDeliveredAgain": "No further usage was lost. What was lost before stays missing from the costs.",
	}
	for on, want := range map[bool]map[string]string{
		true: {
			"UsageTagsSent":             "All tags are sent again.",
			"UsageTagsReadable":         "The tags of all services can be read again.",
			"UsageResourceLimitCleared": "All resources are recorded one by one again.",
		},
		false: {
			"UsageTagsSent":             "All tags of the projects are sent again.",
			"UsageTagsReadable":         "Resources are no longer recorded one by one, so their tags are not read any more.",
			"UsageResourceLimitCleared": "Resources are no longer recorded one by one, so the maximum does not apply any more.",
		},
	} {
		for k, v := range both {
			want[k] = v
		}
		c := &Collector{Cfg: Config{ResourceRecords: ResourceRecordsConfig{Enabled: on, MaxPerTenant: 5}}}
		st := &InstallState{Tenant: "alice", loop: &loopState{win: &windowState{}}}
		st.loop.win.Whole = (*WholeParts)(nil).add(w)
		got := c.conditions(st, findings{}, true)
		if len(got) != len(want) {
			t.Errorf("records per resource %v: %d conditions, want %d", on, len(got), len(want))
		}
		for _, cd := range got {
			if cd.mark != "" || cd.ended == "" || cd.ended != want[cd.cleared] {
				t.Errorf("records per resource %v, %s: mark %q, message %q, want %q", on, cd.cleared, cd.mark, cd.ended, want[cd.cleared])
			}
		}
	}
}
