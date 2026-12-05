package hostmeter

import (
	"sort"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// Sandbox run namespaces. The platform (Kyverno's background controller) creates them, stamps
// them, and refuses every other identity the stamps (the sandbox namespace guard), so the labels
// and annotations below are as trustworthy as krateo.io/tenant-user is on a tenant namespace.
const (
	// SandboxRunLabel marks a sandbox run namespace. It is the recognition rule, not the
	// namespace name: the guard protects the name prefix and this label alike, so a namespace
	// that carries it was created by the platform.
	SandboxRunLabel = "krateo.io/sandbox-run-id"
	// SandboxBlueprintLabel names the blueprint (the blueprint record name) the run tests.
	SandboxBlueprintLabel = "krateo.io/sandbox-blueprint"
	// SandboxTenantAnnotation is the tenant the run's usage is reported under.
	SandboxTenantAnnotation = "krateo.io/tenant-username"
	// ChartDigestAnnotation is the chart digest the run installs, set at creation from the
	// blueprint record and immutable afterwards.
	ChartDigestAnnotation = "krateo.io/chart-digest"
)

// Reasons a sandbox run namespace is refused attribution to its blueprint.
const (
	RefusedAbsent    = "absent"
	RefusedMalformed = "malformed"
	RefusedMismatch  = "mismatch"
)

// SandboxRun is what the meter reads of one sandbox run namespace.
type SandboxRun struct {
	Tenant    string
	Blueprint string
	// Digest is the krateo.io/chart-digest annotation, verbatim ("" when absent).
	Digest string
}

// sandboxVerdict decides where a run namespace's usage goes. The usage of a run is attributed to
// its blueprint only if the namespace's chart digest equals the blueprint record's approved.digest;
// anything else (no digest, a malformed one, another digest, no approved digest to compare with)
// is billed as _unattributed, never dropped. refused is the reason, empty on a match.
func sandboxVerdict(run SandboxRun, records map[string]blueprintindex.Record) (v verdict, refused string) {
	switch {
	case run.Digest == "":
		refused = RefusedAbsent
	case !blueprintindex.ValidDigest(run.Digest):
		refused = RefusedMalformed
	default:
		rec, ok := records[run.Blueprint]
		if !ok || run.Blueprint == "" || rec.Approved == "" || rec.Approved != run.Digest {
			refused = RefusedMismatch
		}
	}
	if refused != "" {
		return verdict{blueprint: BlueprintUnattributed, reason: "sandbox_digest_" + refused}, refused
	}
	if records[run.Blueprint].Metering == blueprintindex.ModeAdapter {
		// Same rule as every adapter-mode blueprint: its adapter is the bill.
		return verdict{skip: true, reason: "adapter"}, ""
	}
	return verdict{blueprint: run.Blueprint}, ""
}

// resolveSandboxes returns the verdict of every run namespace, counts and logs each refusal once
// per (namespace, reason), and forgets the namespaces that are gone.
func (r *Runner) resolveSandboxes(runs map[string]SandboxRun, records map[string]blueprintindex.Record) map[string]verdict {
	if r.sbxRefused == nil {
		r.sbxRefused = map[string]struct{}{}
	}
	names := make([]string, 0, len(runs))
	for ns := range runs {
		names = append(names, ns)
	}
	sort.Strings(names)
	out := make(map[string]verdict, len(runs))
	live := map[string]struct{}{}
	for _, ns := range names {
		v, refused := sandboxVerdict(runs[ns], records)
		out[ns] = v
		if refused == "" {
			continue
		}
		key := ns + "\x00" + refused
		live[key] = struct{}{}
		if _, done := r.sbxRefused[key]; done {
			continue
		}
		r.sbxRefused[key] = struct{}{}
		r.Metrics.sandboxRefused(refused)
		r.Log.Info("sandbox run namespace not attributed to its blueprint; usage billed as _unattributed",
			"namespace", ns, "blueprint", runs[ns].Blueprint, "reason", refused, "chartDigest", clip(runs[ns].Digest))
	}
	for key := range r.sbxRefused {
		if _, ok := live[key]; !ok {
			delete(r.sbxRefused, key)
		}
	}
	return out
}

// clip bounds an annotation value before it is logged.
func clip(s string) string {
	if len(s) > 80 {
		return s[:80] + "..."
	}
	return s
}
