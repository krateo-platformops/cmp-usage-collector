// Package blueprintindex reads the blueprint records of the parent (the approved-record
// mapping). It answers two questions and nothing else:
//
//   - which blueprint does a composition Kind belong to (KindMap), and how is that blueprint
//     metered (host/child reader, or adapter);
//   - what chart digest was approved for a blueprint (Record.Approved), which a sandbox run
//     namespace must carry to be attributed to its blueprint.
//
// The records are ConfigMaps blueprint-record-<name> in the namespace krateo-blueprint-records.
// Only what was approved is read; the pending submission is never read.
package blueprintindex

import (
	"regexp"
	"sort"
	"strings"
	"unicode"

	corev1 "k8s.io/api/core/v1"
)

// Names and keys of the blueprint records.
const (
	Namespace    = "krateo-blueprint-records"
	RecordPrefix = "blueprint-record-"

	KeyApproved = "approved.digest"
	// KeyApprovedMetering is adapter | host; absent means host.
	KeyApprovedMetering = "approved.metering"
	KeyChartURL         = "chart.url"

	ModeHost    = "host"
	ModeAdapter = "adapter"
)

var (
	digestRE    = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	chartURLRE  = regexp.MustCompile(`^oci://[^ ]+/[^/ ]+$`)
	blueprintRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
)

// ValidDigest reports whether s is a sha256 digest, lowercase hex.
func ValidDigest(s string) bool { return digestRE.MatchString(s) }

// Record is what is read of a blueprint record: only what was approved.
type Record struct {
	// Approved is approved.digest, empty when absent or not a valid sha256 digest.
	Approved string
	// Metering is approved.metering: ModeHost or ModeAdapter (absent means host). Valid is
	// false for any other value, which the rollout guard refuses; such a record is not usable.
	Metering string
	Valid    bool
	// ChartURL is chart.url, verbatim.
	ChartURL string
}

// ParseRecord reads a blueprint record ConfigMap.
func ParseRecord(cm *corev1.ConfigMap) Record {
	rec := Record{Approved: strings.TrimSpace(cm.Data[KeyApproved]), Valid: true, ChartURL: strings.TrimSpace(cm.Data[KeyChartURL])}
	if !ValidDigest(rec.Approved) {
		rec.Approved = ""
	}
	switch m := strings.TrimSpace(cm.Data[KeyApprovedMetering]); m {
	case "", ModeHost:
		rec.Metering = ModeHost
	case ModeAdapter:
		rec.Metering = m
	default:
		rec.Approved, rec.Valid = "", false
	}
	return rec
}

// KindOf is the composition Kind the selfservice rollout gives a blueprint, mirrored from its
// rolloutComponents helper: the CHART name (the last segment of the record's chart.url, not the
// blueprint name), "_" read as "-", split on "-", each part title-cased (Sprig title: the first
// letter of each word upper-cased) and concatenated. ok is false when chart.url is not
// oci://<repo>/<chart>.
func KindOf(chartURL string) (kind string, ok bool) {
	if !chartURLRE.MatchString(chartURL) {
		return "", false
	}
	chart := chartURL[strings.LastIndex(chartURL, "/")+1:]
	for _, part := range strings.Split(strings.ReplaceAll(chart, "_", "-"), "-") {
		kind += title(part)
	}
	return kind, kind != ""
}

// title upper-cases the first letter of each word, as strings.Title does (a word starts after
// anything that is not a letter, digit or underscore).
func title(s string) string {
	prev := ' '
	return strings.Map(func(r rune) rune {
		isSep := !(unicode.IsLetter(prev) || unicode.IsDigit(prev) || prev == '_')
		prev = r
		if isSep {
			return unicode.ToTitle(r)
		}
		return r
	}, s)
}

// Entry is what a composition Kind resolves to.
type Entry struct {
	Blueprint string
	// Metering is ModeHost or ModeAdapter.
	Metering string
}

// KindMap maps a composition Kind to its blueprint.
type KindMap map[string]Entry

// UnreadableRecords names the blueprint records BuildKindMap leaves out because they cannot be read right now: a record that is not valid
// (for instance one being rewritten) or whose chart.url yields no Kind. The record is there, only its content is not usable, so the Kind
// it served is unknown, not gone. Records that clash on one Kind are not listed: that is a decision, not a missing read.
func UnreadableRecords(cms []corev1.ConfigMap) []string {
	var out []string
	for i := range cms {
		name, ok := strings.CutPrefix(cms[i].Name, RecordPrefix)
		if !ok || !blueprintRE.MatchString(name) {
			continue
		}
		rec := ParseRecord(&cms[i])
		if !rec.Valid {
			out = append(out, name)
			continue
		}
		if _, ok := KindOf(rec.ChartURL); !ok {
			out = append(out, name)
		}
	}
	sort.Strings(out)
	return out
}

// BuildKindMap derives the Kind -> blueprint mapping from the blueprint records: a valid
// blueprint name, a usable record and a chart.url the rollout accepts. Two blueprints that yield
// one Kind are both dropped: the Kind would not identify a blueprint. Records are never read for
// anything a tenant can write.
func BuildKindMap(cms []corev1.ConfigMap) KindMap {
	out := KindMap{}
	clash := map[string]bool{}
	for i := range cms {
		name, ok := strings.CutPrefix(cms[i].Name, RecordPrefix)
		if !ok || !blueprintRE.MatchString(name) {
			continue
		}
		rec := ParseRecord(&cms[i])
		if !rec.Valid {
			continue
		}
		k, ok := KindOf(rec.ChartURL)
		if !ok {
			continue
		}
		if prev, dup := out[k]; dup && prev.Blueprint != name {
			clash[k] = true
		}
		out[k] = Entry{Blueprint: name, Metering: rec.Metering}
	}
	for k := range clash {
		delete(out, k)
	}
	return out
}
