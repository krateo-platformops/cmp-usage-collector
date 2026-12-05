package hostmeter

import "strings"

// Rollout stages, as the blueprint rollout record spells them.
const (
	StageSelected = "selected"
	StageAll      = "all"
)

// Grants is which blueprints are rolled out to which tenants: the platform's blueprint rollout
// ConfigMap, read-only. Its flat keys are "<blueprint>.stage" (platform | selected | all) and
// "<blueprint>.tenants" (comma-separated krateo.io/tenant-user values, used at stage selected).
// A digest match counts for a blueprint only when the pod's tenant holds the grant.
type Grants struct {
	stage   map[string]string
	tenants map[string]map[string]struct{}
}

// ParseGrants reads the rollout ConfigMap's data. nil data is an empty set of grants.
func ParseGrants(data map[string]string) *Grants {
	g := &Grants{stage: map[string]string{}, tenants: map[string]map[string]struct{}{}}
	for k, v := range data {
		switch {
		case strings.HasSuffix(k, ".stage"):
			g.stage[strings.TrimSuffix(k, ".stage")] = strings.TrimSpace(v)
		case strings.HasSuffix(k, ".tenants"):
			set := map[string]struct{}{}
			for _, t := range strings.Split(v, ",") {
				if t = strings.TrimSpace(t); t != "" {
					set[t] = struct{}{}
				}
			}
			g.tenants[strings.TrimSuffix(k, ".tenants")] = set
		}
	}
	return g
}

// Granted reports whether the blueprint is rolled out to the tenant: stage all, or stage
// selected with the tenant listed. Stage platform, an unknown stage and no stage grant nothing.
func (g *Grants) Granted(blueprint, tenant string) bool {
	if g == nil {
		return false
	}
	switch g.stage[blueprint] {
	case StageAll:
		return true
	case StageSelected:
		_, ok := g.tenants[blueprint][tenant]
		return ok
	}
	return false
}
