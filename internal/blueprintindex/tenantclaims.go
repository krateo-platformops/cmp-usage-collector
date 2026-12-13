package blueprintindex

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"regexp"
	"sort"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// Tenant claims are image digests a tenant's own compositions report running (an image the
// tenant chose, for example an overridden image digest), recorded per tenant and per blueprint.
// They are a second, tenant-scoped table beside the global index. They are never merged into the
// global entries: the meter consults a tenant's claims only when the global index knows nothing
// about the digest, so a claim can never move a digest the platform, an adapter or another
// blueprint already owns.
//
//	namespace krateo-blueprint-records, name blueprint-tenant-images-<tenant>
//	labels    krateo.io/blueprint-tenant-images=true, krateo.io/tenant-user=<tenant>
//	data      <blueprint>: comma-separated, sorted image digests
const (
	TenantCMPrefix    = "blueprint-tenant-images-"
	LabelTenantIndex  = "krateo.io/blueprint-tenant-images"
	LabelTenantOfList = "krateo.io/tenant-user"
)

var blueprintNameRE = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)

// TenantClaimsName is the ConfigMap name of a tenant's claims. A tenant id that is not a valid
// ConfigMap name suffix is hashed, deterministically, so the name never depends on escaping.
func TenantClaimsName(tenant string) string {
	if len(validation.IsDNS1123Subdomain(TenantCMPrefix+tenant)) == 0 {
		return TenantCMPrefix + tenant
	}
	sum := sha256.Sum256([]byte(tenant))
	return TenantCMPrefix + "h-" + hex.EncodeToString(sum[:])[:24]
}

// TenantClaims is one tenant's claims: blueprint -> image digests.
type TenantClaims struct {
	Tenant      string
	ByBlueprint map[string]map[string]struct{}
}

// NewTenantClaims returns an empty set for the tenant.
func NewTenantClaims(tenant string) *TenantClaims {
	return &TenantClaims{Tenant: tenant, ByBlueprint: map[string]map[string]struct{}{}}
}

// DecodeTenantClaims reads a tenant claims ConfigMap. A malformed value is an error, never
// silently dropped; keys that are not blueprint names are ignored.
func DecodeTenantClaims(cm *corev1.ConfigMap) (*TenantClaims, error) {
	tc := NewTenantClaims(cm.Labels[LabelTenantOfList])
	for bp, v := range cm.Data {
		if !blueprintNameRE.MatchString(bp) {
			continue
		}
		set := map[string]struct{}{}
		for _, d := range strings.Split(v, ",") {
			if d == "" {
				continue
			}
			if !ValidDigest(d) {
				return nil, fmt.Errorf("%s/%s key %s: %q is not a sha256 digest", cm.Namespace, cm.Name, bp, d)
			}
			set[d] = struct{}{}
		}
		tc.ByBlueprint[bp] = set
	}
	return tc, nil
}

// Merge appends digests under a blueprint and returns how many were new. Nothing is removed.
func (t *TenantClaims) Merge(blueprint string, digests []string) int {
	set := t.ByBlueprint[blueprint]
	if set == nil {
		set = map[string]struct{}{}
		t.ByBlueprint[blueprint] = set
	}
	n := 0
	for _, d := range digests {
		if _, ok := set[d]; !ok {
			set[d] = struct{}{}
			n++
		}
	}
	return n
}

// Contains reports whether every claim of old is present in t (the append-only invariant).
func (t *TenantClaims) Contains(old *TenantClaims) bool {
	for bp, set := range old.ByBlueprint {
		for d := range set {
			if _, ok := t.ByBlueprint[bp][d]; !ok {
				return false
			}
		}
	}
	return true
}

// Size is the number of data bytes the claims occupy in a ConfigMap.
func (t *TenantClaims) Size() int {
	n := 0
	for bp, set := range t.ByBlueprint {
		n += len(bp) + len(set)*(len("sha256:")+64+1)
	}
	return n
}

// Encode writes the claims into cm, leaving keys it does not own untouched.
func (t *TenantClaims) Encode(cm *corev1.ConfigMap) {
	if cm.Labels == nil {
		cm.Labels = map[string]string{}
	}
	cm.Labels[LabelTenantIndex] = "true"
	cm.Labels[LabelTenantOfList] = t.Tenant
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	for bp, set := range t.ByBlueprint {
		cm.Data[bp] = strings.Join(sortedKeys(set), ",")
	}
}

// ClaimSet is every tenant's claims, as the meter reads them.
type ClaimSet struct {
	byTenant map[string]map[string]map[string]struct{} // tenant -> digest -> blueprints
	// Version identifies the exact content (names and resourceVersions).
	Version string
}

// BuildClaims assembles the claim set. A ConfigMap that does not decode, or that names no
// tenant, is skipped and returned in bad: one broken entry cannot blind the meter to the others,
// and it contributes nothing.
func BuildClaims(cms []corev1.ConfigMap) (cs *ClaimSet, bad []string) {
	cs = &ClaimSet{byTenant: map[string]map[string]map[string]struct{}{}}
	var ids []string
	for i := range cms {
		cm := &cms[i]
		ids = append(ids, cm.Name+"@"+cm.ResourceVersion)
		tc, err := DecodeTenantClaims(cm)
		if err != nil {
			bad = append(bad, err.Error())
			continue
		}
		if tc.Tenant == "" {
			bad = append(bad, fmt.Sprintf("%s/%s has no %s label", cm.Namespace, cm.Name, LabelTenantOfList))
			continue
		}
		m := cs.byTenant[tc.Tenant]
		if m == nil {
			m = map[string]map[string]struct{}{}
			cs.byTenant[tc.Tenant] = m
		}
		for bp, set := range tc.ByBlueprint {
			for d := range set {
				if m[d] == nil {
					m[d] = map[string]struct{}{}
				}
				m[d][bp] = struct{}{}
			}
		}
	}
	if len(ids) > 0 {
		sort.Strings(ids)
		sum := sha256.Sum256([]byte(strings.Join(ids, ",")))
		cs.Version = hex.EncodeToString(sum[:])[:12]
	}
	return cs, bad
}

// Lookup returns the sorted blueprints this tenant claims the digest for. It never reads another
// tenant's claims.
func (cs *ClaimSet) Lookup(tenant, digest string) []string {
	if cs == nil {
		return nil
	}
	return sortedKeys(cs.byTenant[tenant][digest])
}
