package childreader

import (
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"k8s.io/apimachinery/pkg/util/validation"
)

// Tags: the values of a few configured labels of a composition, copied onto the usage rows that belong to it, so showback can aggregate
// by them (its per-tag rollups). The keys are configuration, never a default; a composition's other labels are never copied.
//
// A tenant can set the labels of its own compositions to anything a label may hold, so the keys are bounded and checked when the process
// starts, and every value is checked again when it is read (a value that fails is left out, as if the label were absent, and counted).

// Limits on the tag configuration and on one tag value.
const (
	// MaxTagKeys bounds the configured keys: every key is one more tag on every row, and one more partition in showback's per-tag rollup.
	MaxTagKeys = 16
	// MaxTagValueLen is the longest tag value taken, in bytes (a label value is at most 63 characters already: this is the limit that
	// holds when the API server's own check is not the one in front).
	MaxTagValueLen = 63
)

// reservedTagKeys are the tags this collector, showback or the other writers set themselves: a configured key never shadows one.
var reservedTagKeys = map[string]bool{
	"basis": true, "composition_id": true, "blueprint_version": true, "registry": true, "storage_class": true,
	"class": true, "sandbox_run_id": true, "charge": true, "charge_type": true,
}

// ParseTagKeys reads the configured tag keys (comma separated, spaces around a key ignored, empty entries skipped). Each must be a valid
// label key (the key of a label is the key of the tag), not a reserved tag name, and appear once; at most MaxTagKeys.
func ParseTagKeys(csv string) ([]string, error) {
	var keys []string
	seen := map[string]bool{}
	for _, k := range strings.Split(csv, ",") {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if errs := validation.IsQualifiedName(k); len(errs) > 0 {
			return nil, fmt.Errorf("tag key %q is not a valid label key: %s", k, strings.Join(errs, "; "))
		}
		if len(k) > 63 {
			return nil, fmt.Errorf("tag key %q is longer than 63 bytes, which showback accepts", k)
		}
		if reservedTagKeys[k] {
			return nil, fmt.Errorf("tag key %q is a tag the collector or showback sets itself", k)
		}
		if seen[k] {
			return nil, fmt.Errorf("tag key %q is listed twice", k)
		}
		seen[k] = true
		keys = append(keys, k)
	}
	if len(keys) > MaxTagKeys {
		return nil, errors.New(fmt.Sprintf("%d tag keys: at most %d", len(keys), MaxTagKeys))
	}
	return keys, nil
}

// TagValueOK reports whether v may become a tag value: non-empty, valid UTF-8, at most MaxTagValueLen bytes, no control character.
func TagValueOK(v string) (ok bool, reason string) {
	switch {
	case v == "":
		return false, "empty"
	case len(v) > MaxTagValueLen:
		return false, "too_long"
	case !utf8.ValidString(v):
		return false, "invalid"
	}
	for _, r := range v {
		if unicode.IsControl(r) {
			return false, "invalid"
		}
	}
	return true, ""
}

// PickTags returns the configured keys' values among labels. A key that is absent, empty or refused by TagValueOK is left out (never
// invented, never a placeholder), and nothing but the configured keys is read. dropped counts the refused values by reason (an absent
// or empty label is not a drop). The result is nil when nothing is left.
func PickTags(labels map[string]string, keys []string) (tags map[string]string, dropped map[string]int) {
	for _, k := range keys {
		v, has := labels[k]
		if !has {
			continue
		}
		ok, reason := TagValueOK(v)
		if !ok {
			if reason != "empty" {
				if dropped == nil {
					dropped = map[string]int{}
				}
				dropped[reason]++
			}
			continue
		}
		if tags == nil {
			tags = map[string]string{}
		}
		tags[k] = v
	}
	return tags, dropped
}

// tagSnap is the tags of every composition of a child as one poll read them.
type tagSnap struct {
	at     time.Time
	byComp map[string]map[string]string
}

// recordTags remembers what the poll at `at` read and forgets what no window still open or waiting to be written can need: the
// snapshots older than keep, except the newest of them (the one a window that ended just before the cut still uses).
func (st *childState) recordTags(at time.Time, byComp map[string]map[string]string, keep time.Duration) {
	st.tagSnaps = append(st.tagSnaps, tagSnap{at: at, byComp: byComp})
	cut := at.Add(-keep)
	i := 0
	for i+1 < len(st.tagSnaps) && st.tagSnaps[i+1].at.Before(cut) {
		i++
	}
	st.tagSnaps = st.tagSnaps[i:]
}

// stampTags sets, on each closed window, the tags of the compositions as the last poll at or before the window's end read them (a label
// changed after the window ended does not reach it; one changed inside it counts from the poll that read it). With no poll before the end
// (a child first read after it) the oldest poll is used. The caller holds st.mu.
func (st *childState) stampTags(cs []Closed) {
	if len(st.tagSnaps) == 0 {
		return
	}
	for i := range cs {
		snap := st.tagSnaps[0]
		for _, s := range st.tagSnaps {
			if s.at.After(cs[i].End) {
				break
			}
			snap = s
		}
		cs[i].Tags = snap.byComp
	}
}
