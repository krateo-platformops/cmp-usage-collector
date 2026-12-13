package hostmeter

import (
	"fmt"
	"sort"
	"time"
)

// FootprintMarker is the fixed text of the log line an Alert counts (the chart's
// platform-footprint Alert matches it). One line per tenant and window while the tenant stays
// above the threshold.
const FootprintMarker = "cmp.platform_footprint.exceeded"

// platformUse is one tenant's _platform usage in a window, summed over its namespaces: the same
// max(requested, used) the posted records carry.
type platformUse struct{ cpu, memGiB float64 }

// checkFootprint compares each tenant's _platform usage of the window just written with
// Factor x the expected footprint. It sets a gauge and logs a marker line; it reads what the
// records computed and writes nothing back, so it can never change billing.
//
// Why: a digest in the platform entry is metered free, so a tenant that runs a general-purpose
// image the platform also runs gets that compute for free. A digest proves bytes, not purpose;
// this makes an abnormal amount of it visible to an operator.
func (r *Runner) checkFootprint(ws time.Time) {
	fp := r.Cfg.Footprint
	if !fp.Enabled || fp.CPUCores <= 0 || fp.MemoryGiB <= 0 || fp.Factor <= 0 {
		return
	}
	r.Metrics.fpRatio.Reset()
	tenants := make([]string, 0, len(r.platform))
	for t := range r.platform {
		tenants = append(tenants, t)
	}
	sort.Strings(tenants)
	for _, t := range tenants {
		u := r.platform[t]
		for _, c := range []struct {
			resource      string
			used, expects float64
		}{{"cpu", u.cpu, fp.CPUCores}, {"memory", u.memGiB, fp.MemoryGiB}} {
			ratio := c.used / c.expects
			r.Metrics.fpRatio.WithLabelValues(t, c.resource).Set(ratio)
			if ratio > fp.Factor {
				r.Metrics.fpExceeded.WithLabelValues(c.resource).Inc()
				r.Log.Info(fmt.Sprintf("%s tenant=%s resource=%s", FootprintMarker, t, c.resource),
					"windowStart", ws, "used", c.used, "expected", c.expects, "ratio", ratio, "factor", fp.Factor)
			}
		}
	}
}
