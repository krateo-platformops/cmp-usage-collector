// Package tags decides which tags of a tenant's resource go on a usage record.
//
// A tag is written by whoever administers the measured service, so it is untrusted text. A key the platform or the collector writes
// itself is never taken from one (Unreserved). For records per resource (Clean) a tag must also have the service contract's form; a dot
// in the key is allowed too, because showback stores and queries it. A tag that may not be sent is left out WHOLE, never shortened (a cut
// value would be another value), and counted by its reason. Neither its key nor its value is reported anywhere.
package tags

import (
	"regexp"
	"slices"
	"sort"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Limits of Clean. Key and value are the service contract's; MaxPerRecord is the most one Neutron resource can hold.
const (
	MaxPerRecord = 50
	MaxValueLen  = 63
)

var keyRe = regexp.MustCompile(`^[A-Za-z0-9]([A-Za-z0-9._-]{0,61}[A-Za-z0-9])?$`)

// Reserved are the platform's own keys (service contract, "Reserved tag keys") and the tag showback marks its own rows with. Everything
// under OwnPrefix is the collector's.
var Reserved = map[string]bool{
	"basis": true, "composition_id": true, "blueprint_version": true, "registry": true, "storage_class": true, "class": true,
	"sandbox_run_id": true, "charge": true, "charge_type": true, "krateo.io/request-defaults": true,
}

// OwnPrefix is the prefix of the keys the collector writes itself.
const OwnPrefix = "cmp.krateo.io/"

// Reasons a tag is left out.
const (
	ReasonReserved  = "reserved"  // the key is the platform's or the collector's
	ReasonKey       = "key"       // the key does not have the contract's form
	ReasonValue     = "value"     // the value is too long (for a label: or empty), not text, or holds a control character
	ReasonDuplicate = "duplicate" // the resource carries the key more than once
	ReasonTooMany   = "too_many"  // the record already carries as many tags as it may
)

// Dropped counts the tags left out, by reason.
type Dropped map[string]int

// Add adds the counts of o.
func (d Dropped) Add(o Dropped) {
	for r, n := range o {
		d[r] += n
	}
}

// Total is the number of tags left out.
func (d Dropped) Total() int {
	n := 0
	for _, v := range d {
		n += v
	}
	return n
}

// ValidKey reports whether k has the form of a tag key.
func ValidKey(k string) bool { return keyRe.MatchString(k) }

func reasonOf(k, v string) string {
	switch {
	case Reserved[k] || strings.HasPrefix(k, OwnPrefix):
		return ReasonReserved
	case !ValidKey(k):
		return ReasonKey
	case len(v) > MaxValueLen || !utf8.ValidString(v) || strings.IndexFunc(v, unicode.IsControl) >= 0:
		return ReasonValue
	}
	return ""
}

// Clean returns the tags of in that may be sent, and counts the others.
func Clean(in map[string]string) (map[string]string, Dropped) {
	out, dropped := map[string]string{}, Dropped{}
	for k, v := range in {
		if r := reasonOf(k, v); r != "" {
			dropped[r]++
			continue
		}
		out[k] = v
	}
	return out, dropped
}

// Unreserved returns the tags of in as they are, whatever their form, without the keys the platform or the collector (own) writes: an
// update must not change the tags a customer finds on the records of a project. The keys left out are counted.
func Unreserved(in map[string]string, own ...string) (map[string]string, Dropped) {
	out, dropped := map[string]string{}, Dropped{}
	for k, v := range in {
		if Reserved[k] || slices.Contains(own, k) {
			dropped[ReasonReserved]++
			continue
		}
		out[k] = v
	}
	return out, dropped
}

// Split reads resource tags: each is split on the FIRST "=", and a tag without one is a key with an empty value. The order a service
// lists tags in means nothing, so of several values of one key the first in sorted order is taken and the others are counted.
func Split(raw []string) (map[string]string, Dropped) {
	sorted := append([]string(nil), raw...)
	sort.Strings(sorted)
	out, dropped := map[string]string{}, Dropped{}
	for _, t := range sorted {
		k, v, _ := strings.Cut(t, "=")
		if _, ok := out[k]; ok {
			dropped[ReasonDuplicate]++
			continue
		}
		out[k] = v
	}
	return out, dropped
}

// Merge puts clean layers together, the first layer winning for a key, up to MaxPerRecord tags (the layers in order, their keys sorted).
func Merge(layers ...map[string]string) (map[string]string, Dropped) {
	out, dropped := map[string]string{}, Dropped{}
	for _, l := range layers {
		keys := make([]string, 0, len(l))
		for k := range l {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			if _, ok := out[k]; ok {
				continue
			}
			if len(out) >= MaxPerRecord {
				dropped[ReasonTooMany]++
				continue
			}
			out[k] = l[k]
		}
	}
	return out, dropped
}

// KeyList reads a published list of tag keys, separated by commas, blanks or line breaks, in its order and each key once. An entry that is
// no tag key, or is reserved, is left out.
func KeyList(raw string) []string {
	var out []string
	for _, k := range strings.FieldsFunc(raw, func(r rune) bool { return r == ',' || r == ' ' || r == '\t' || r == '\n' || r == '\r' }) {
		if ValidKey(k) && !Reserved[k] && !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	return out
}

// FromLabels returns the labels whose key is in keys and that may be sent as tags, at most limit of them: the first ones in the order of
// keys, so which are sent does not change from one reading to the next. An empty value is no tag. Labels of other keys are not looked at;
// those of keys that are not sent are counted.
func FromLabels(labels map[string]string, keys []string, limit int) (map[string]string, Dropped) {
	out, dropped := map[string]string{}, Dropped{}
	for _, k := range keys {
		v, ok := labels[k]
		if !ok {
			continue
		}
		reason := reasonOf(k, v)
		switch {
		case reason == "" && v == "":
			reason = ReasonValue
		case reason == "" && len(out) >= limit:
			reason = ReasonTooMany
		}
		if reason != "" {
			dropped[reason]++
			continue
		}
		out[k] = v
	}
	return out, dropped
}
