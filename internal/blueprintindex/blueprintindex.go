// Package blueprintindex is the shape of the parent-side blueprint image index: which image
// digests belong to which approved blueprint chart. It is the join table the host meter uses to
// attribute a host pod's container to a blueprint, and what the index writer appends to.
//
// One ConfigMap per blueprint, in the namespace that holds the blueprint records:
//
//	namespace krateo-blueprint-records, name blueprint-images-<blueprint>
//	labels    krateo.io/blueprint-images=true, krateo.io/blueprint=<blueprint>
//	data      metering: host | adapter
//	          sha256-<64 hex of the chart digest>: comma-separated, sorted image digests (empty allowed)
//
// The index is append-only: a chart digest key, once written, only ever gains image digests, so
// the images of an older approved version stay attributable while tenants still run it.
package blueprintindex

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
)

// Names and keys of the index and of the blueprint records it is anchored on.
const (
	Namespace    = "krateo-blueprint-records"
	CMPrefix     = "blueprint-images-"
	RecordPrefix = "blueprint-record-"

	LabelIndex     = "krateo.io/blueprint-images"
	LabelBlueprint = "krateo.io/blueprint"

	KeyMetering = "metering"
	KeyApproved = "approved.digest"
	// KeyApprovedMetering is the record key the index metering must equal (adapter | host;
	// absent means host).
	KeyApprovedMetering = "approved.metering"

	ModeHost    = "host"
	ModeAdapter = "adapter"
)

var digestRE = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

// ValidDigest reports whether s is a sha256 digest, lowercase hex.
func ValidDigest(s string) bool { return digestRE.MatchString(s) }

// ParseImageID extracts the content digest from a kubelet imageID. Runtimes differ in the
// prefix (docker-pullable://, docker://, none) and the form: <repo>@sha256:<hex> for a pulled
// image, plain sha256:<hex> for an image loaded without a repo digest. Only the digest is used:
// tags and the image field are tenant-writable and mutable.
func ParseImageID(id string) (string, bool) {
	s := id
	if i := strings.LastIndex(s, "@"); i >= 0 {
		s = s[i+1:]
	} else {
		s = strings.TrimPrefix(s, "docker://")
		s = strings.TrimPrefix(s, "docker-pullable://")
		if i := strings.LastIndex(s, "/"); i >= 0 {
			s = s[i+1:]
		}
	}
	if ValidDigest(s) {
		return s, true
	}
	return "", false
}

// ChartKey is the ConfigMap data key for a chart digest (a colon is not allowed in a key).
func ChartKey(chartDigest string) string {
	return strings.Replace(chartDigest, ":", "-", 1)
}

// ChartDigestOfKey inverts ChartKey; ok is false for any key that is not an images key.
func ChartDigestOfKey(key string) (string, bool) {
	d := strings.Replace(key, "-", ":", 1)
	return d, ValidDigest(d)
}

// Blueprint is one blueprint's index entry.
type Blueprint struct {
	Name string
	// Mode is how the blueprint is metered: host (this meter) or adapter (provider-side
	// metering, which the host meter must skip). Empty means the entry carries none.
	Mode string
	// Charts maps an approved chart digest to the image digests of that chart.
	Charts map[string]map[string]struct{}
}

// NewBlueprint returns an empty entry.
func NewBlueprint(name string) *Blueprint {
	return &Blueprint{Name: name, Charts: map[string]map[string]struct{}{}}
}

// Decode reads a blueprint's index ConfigMap. Keys it does not know are ignored; a malformed
// images value is an error, never silently dropped.
func Decode(cm *corev1.ConfigMap) (*Blueprint, error) {
	name := cm.Labels[LabelBlueprint]
	if name == "" {
		name = strings.TrimPrefix(cm.Name, CMPrefix)
	}
	b := NewBlueprint(name)
	b.Mode = strings.TrimSpace(cm.Data[KeyMetering])
	for k, v := range cm.Data {
		cd, ok := ChartDigestOfKey(k)
		if !ok {
			continue
		}
		set := map[string]struct{}{}
		for _, line := range strings.Split(v, ",") {
			if line == "" {
				continue
			}
			if !ValidDigest(line) {
				return nil, fmt.Errorf("%s/%s key %s: %q is not a sha256 digest", cm.Namespace, cm.Name, k, line)
			}
			set[line] = struct{}{}
		}
		b.Charts[cd] = set
	}
	return b, nil
}

// Merge appends image digests under a chart digest and returns how many were new. Nothing is
// ever removed: this is the append-only rule.
func (b *Blueprint) Merge(chartDigest string, images []string) int {
	set := b.Charts[chartDigest]
	if set == nil {
		set = map[string]struct{}{}
		b.Charts[chartDigest] = set
	}
	added := 0
	for _, d := range images {
		if _, ok := set[d]; !ok {
			set[d] = struct{}{}
			added++
		}
	}
	return added
}

// Encode writes the entry into cm (labels and data) and leaves every key it does not own
// untouched, so a concurrent unknown key is never dropped.
func (b *Blueprint) Encode(cm *corev1.ConfigMap) {
	if cm.Labels == nil {
		cm.Labels = map[string]string{}
	}
	cm.Labels[LabelIndex] = "true"
	cm.Labels[LabelBlueprint] = b.Name
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	if b.Mode != "" {
		cm.Data[KeyMetering] = b.Mode
	}
	for cd, set := range b.Charts {
		cm.Data[ChartKey(cd)] = strings.Join(sortedKeys(set), ",")
	}
}

// Size is the number of bytes the entry's data occupies in a ConfigMap.
func (b *Blueprint) Size() int {
	n := len(KeyMetering) + len(b.Mode)
	for cd, set := range b.Charts {
		n += len(ChartKey(cd)) + len(set)*(len("sha256:")+64+1)
	}
	return n
}

// Contains reports whether every chart digest and image digest of old is present in b: the
// append-only invariant.
func (b *Blueprint) Contains(old *Blueprint) bool {
	for cd, set := range old.Charts {
		cur, ok := b.Charts[cd]
		if !ok {
			return false
		}
		for d := range set {
			if _, ok := cur[d]; !ok {
				return false
			}
		}
	}
	return true
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Index is the join table the meter reads: image digest -> blueprints, blueprint -> mode.
type Index struct {
	byDigest map[string]map[string]struct{}
	modes    map[string]string
	// Version identifies the exact index content (names and resourceVersions), recorded as a
	// tag on every record so a past window's attribution is explainable.
	Version string
}

// Build assembles the index from the blueprints' ConfigMaps. A ConfigMap that does not decode
// is skipped and returned in bad, so one broken entry cannot blind the meter to the others.
func Build(cms []corev1.ConfigMap) (ix *Index, bad []string) {
	ix = &Index{byDigest: map[string]map[string]struct{}{}, modes: map[string]string{}}
	var ids []string
	for i := range cms {
		cm := &cms[i]
		ids = append(ids, cm.Name+"@"+cm.ResourceVersion)
		b, err := Decode(cm)
		if err != nil {
			bad = append(bad, err.Error())
			continue
		}
		ix.modes[b.Name] = b.Mode
		for _, set := range b.Charts {
			for d := range set {
				if ix.byDigest[d] == nil {
					ix.byDigest[d] = map[string]struct{}{}
				}
				ix.byDigest[d][b.Name] = struct{}{}
			}
		}
	}
	sort.Strings(ids)
	sum := sha256.Sum256([]byte(strings.Join(ids, ",")))
	ix.Version = hex.EncodeToString(sum[:])[:12]
	return ix, bad
}

// Lookup returns the sorted blueprints whose approved charts ship the image digest.
func (ix *Index) Lookup(digest string) []string {
	if ix == nil {
		return nil
	}
	return sortedKeys(ix.byDigest[digest])
}

// Mode returns the blueprint's metering mode; an entry that carries none is host-metered.
func (ix *Index) Mode(blueprint string) string {
	if m := ix.modes[blueprint]; m != "" {
		return m
	}
	return ModeHost
}

// Record is what the meter and the writer read of a blueprint record
// (krateo-blueprint-records/blueprint-record-<name>): only what was approved.
type Record struct {
	// Approved is approved.digest, empty when absent or not a valid sha256 digest.
	Approved string
	// Metering is approved.metering: ModeHost or ModeAdapter (absent means host). Valid is
	// false for any other value, which the rollout guard refuses; such a record is not usable.
	Metering string
	Valid    bool
}

// ParseRecord reads a blueprint record ConfigMap. The pending submission's chart.* keys are
// never read.
func ParseRecord(cm *corev1.ConfigMap) Record {
	rec := Record{Approved: strings.TrimSpace(cm.Data[KeyApproved]), Valid: true}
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
