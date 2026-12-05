// Package health is the service contract's HEALTH signal for OpenStack, with the semantics of the
// OpenStack blueprint's contract emitter (krateo-openstack-blueprint
// blueprints/openstack/chart/files/contract-emitter.py, collect_health and probe, identical at
// main 584d9ff and at tag 0.3.21), which this collector replaces as the CMP's single emitter:
//
//   - one row per catalog service that has an endpoint of the configured interface (component =
//     the service type), its status mapped from an UNAUTHENTICATED GET of that endpoint onto
//     exactly OK | Warning | Critical | Unknown (Classify, ClassifyError);
//   - when no catalog service has such an endpoint, the auth URL is probed as "identity";
//   - a "_service" row whose status is the worst of the components (OK < Warning < Unknown <
//     Critical) and whose reason is "worst of components";
//   - record_id = sha256 over the NUL-terminated (org, tenant, service, component, window
//     start as RFC3339) parts, first 32 hex characters; checked_at is the evaluation time.
//
// What the CMP adds (docs/design.md, "Health"): rows carry the CMP tenant the parent knows
// instead of ""; an EXPECTED component (configured per catalog type, expected when the child
// runs the Service that marks it) that is absent from the catalog is a Critical row, so it can
// never drop out of the _service aggregate; and a catalog that cannot be read (child down,
// reader refused, Keystone down) produces Unknown rows rather than no rows.
package health

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"time"
)

// The four statuses of the contract.
const (
	OK       = "OK"
	Warning  = "Warning"
	Critical = "Critical"
	Unknown  = "Unknown"
)

// ServiceComponent is the consolidated row's component name.
const ServiceComponent = "_service"

// WorstReason is the consolidated row's reason.
const WorstReason = "worst of components"

// rank is the emitter's RANK: the worst status wins the consolidation.
var rank = map[string]int{OK: 0, Warning: 1, Unknown: 2, Critical: 3}

// Rank returns a status's severity (OK 0, Warning 1, Unknown 2, Critical 3).
func Rank(status string) int { return rank[status] }

// Worse reports whether a is strictly worse than b.
func Worse(a, b string) bool { return rank[a] > rank[b] }

// Classify is the emitter's per-endpoint criterion on an HTTP answer: below 400, 401 and 403
// are OK (the endpoint answers: a version document such as Glance's "300 Multiple Choices", or
// a refusal of the missing token); 5xx is Critical; any other 4xx is Warning.
func Classify(code int) (status, reason string) {
	r := fmt.Sprintf("http %d", code)
	switch {
	case code < 400 || code == 401 || code == 403:
		return OK, r
	case code >= 500:
		return Critical, r
	default:
		return Warning, r
	}
}

// Transport-level outcomes of a probe, named as the emitter reports them (the Python exception
// type urllib raises for each).
const (
	// ErrTimeout: no answer within the timeout after the connection was made (the emitter's
	// socket.timeout / TimeoutError branch): Unknown, reason "timeout".
	ErrTimeout = "timeout"
	// ErrURL: the connection could not be made (refused, unresolvable, connect timeout, TLS):
	// urllib wraps every such OSError in URLError. Critical.
	ErrURL = "URLError"
	// ErrRemoteDisconnected: the server closed the connection without answering. Critical.
	ErrRemoteDisconnected = "RemoteDisconnected"
	// ErrConnectionReset: the connection was reset while waiting for the answer. Critical.
	ErrConnectionReset = "ConnectionResetError"
)

// ClassifyError is the emitter's criterion on a probe that got no HTTP answer: a timeout is
// Unknown, anything else Critical with the error's name as the reason.
func ClassifyError(kind string) (status, reason string) {
	if kind == ErrTimeout {
		return Unknown, "timeout"
	}
	return Critical, kind
}

// Component is one evaluated component.
type Component struct {
	Name   string `json:"component"`
	Status string `json:"status"`
	Reason string `json:"reason"`
}

// Record is one row of the health table (default.health_records), JSON-encoded with the column
// names for a JSONEachRow insert.
type Record struct {
	RecordID  string `json:"record_id"`
	Org       string `json:"org"`
	Tenant    string `json:"tenant"`
	Blueprint string `json:"blueprint"`
	Component string `json:"component"`
	Status    string `json:"status"`
	Reason    string `json:"reason"`
	CheckedAt string `json:"checked_at"`
}

// RecordID is the emitter's deterministic_id(org, tenant, <blueprint>, component, window), the field the emitter calls service,: sha256
// over the NUL-terminated parts, first 32 hex characters, the window start rendered as UTC
// RFC3339 (whole seconds, no fraction).
func RecordID(org, tenant, blueprint, component string, windowStart time.Time) string {
	h := sha256.New()
	for _, p := range []string{org, tenant, blueprint, component, windowStart.UTC().Format(time.RFC3339)} {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// CheckedAt renders a time as the emitter does ("%Y-%m-%d %H:%M:%S", UTC).
func CheckedAt(t time.Time) string { return t.UTC().Format("2006-01-02 15:04:05") }

// Rows turns evaluated components into records, in order, with the consolidated row last.
func Rows(org, tenant, blueprint string, windowStart, checkedAt time.Time, comps []Component) []Record {
	out := make([]Record, 0, len(comps))
	at := CheckedAt(checkedAt)
	for _, c := range comps {
		out = append(out, Record{
			RecordID: RecordID(org, tenant, blueprint, c.Name, windowStart),
			Org:      org, Tenant: tenant, Blueprint: blueprint,
			Component: c.Name, Status: c.Status, Reason: c.Reason, CheckedAt: at,
		})
	}
	return out
}

// Endpoint is one catalog endpoint.
type Endpoint struct {
	Interface string
	URL       string
}

// CatalogService is one catalog entry.
type CatalogService struct {
	Type      string
	Name      string
	Endpoints []Endpoint
}

// Expected is one component the CMP expects an installation to serve: any of Types in the
// catalog satisfies it (e.g. volumev3|block-storage), and it is expected only when the child
// runs the Service named Marker in the installation's namespace (empty Marker: always).
type Expected struct {
	Types  []string
	Marker string
}

// Name is the component name an absent expected component is reported under (its first type).
func (e Expected) Name() string { return e.Types[0] }

// ParseExpected parses "identity=keystone-api,image=glance-api,volumev3|block-storage=cinder-api"
// (a bare "type" or "type=" is always expected).
func ParseExpected(s string) ([]Expected, error) {
	var out []Expected
	seen := map[string]bool{}
	for _, item := range strings.Split(s, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			continue
		}
		types, marker, _ := strings.Cut(item, "=")
		e := Expected{Marker: strings.TrimSpace(marker)}
		for _, t := range strings.Split(types, "|") {
			t = strings.TrimSpace(t)
			if t == "" || t == ServiceComponent {
				return nil, fmt.Errorf("expected component %q: empty or reserved type", item)
			}
			if seen[t] {
				return nil, fmt.Errorf("expected component type %q listed twice", t)
			}
			seen[t] = true
			e.Types = append(e.Types, t)
		}
		out = append(out, e)
	}
	return out, nil
}

// ProbeFunc probes one advertised URL and returns its status and reason.
type ProbeFunc func(rawURL string) (status, reason string)

// Input is what one installation's evaluation works from.
type Input struct {
	// Interface selects the endpoint probed per catalog service (internal, public, admin).
	Interface string
	// Catalog is the installation's service catalog; CatalogErr, when set, says why it could
	// not be read (then Catalog is ignored).
	Catalog    []CatalogService
	CatalogErr string
	// AuthURL is probed as "identity" when no catalog service has an endpoint of Interface
	// (the emitter's fallback). Empty: not known (no credential to read it from).
	AuthURL string
	// Expected are the components this installation is expected to serve (markers already
	// resolved: only the expected ones are passed).
	Expected []Expected
}

// Evaluate is collect_health for one installation: the catalog's components in catalog order,
// then the expected components the catalog lacks, then "_service", the worst of all of them.
// Probes run concurrently (each is independent: one GET of one endpoint).
func Evaluate(in Input, probe ProbeFunc) []Component {
	type job struct {
		name, url string
	}
	var jobs []job
	present := map[string]bool{}
	if in.CatalogErr == "" {
		for _, svc := range in.Catalog {
			url := ""
			for _, ep := range svc.Endpoints {
				if ep.Interface == in.Interface {
					url = ep.URL
					break
				}
			}
			if url == "" {
				continue
			}
			name := svc.Type
			if name == "" {
				name = svc.Name
			}
			if name == "" {
				name = "unknown"
			}
			jobs = append(jobs, job{name, url})
			present[name] = true
		}
	}
	if len(jobs) == 0 && in.AuthURL != "" {
		// The emitter's fallback: nothing in the catalog to probe, so probe Keystone itself.
		jobs = append(jobs, job{"identity", in.AuthURL})
		present["identity"] = true
	}

	results := make([]Component, len(jobs))
	done := make(chan struct{}, len(jobs))
	for i, j := range jobs {
		go func() {
			st, why := probe(j.url)
			results[i] = Component{Name: j.name, Status: st, Reason: why}
			done <- struct{}{}
		}()
	}
	for range jobs {
		<-done
	}

	comps := mergeDuplicates(results)
	for _, e := range in.Expected {
		satisfied := false
		for _, t := range e.Types {
			if present[t] {
				satisfied = true
			}
		}
		if satisfied {
			continue
		}
		switch {
		case in.CatalogErr != "":
			comps = append(comps, Component{Name: e.Name(), Status: Unknown, Reason: "catalog unavailable: " + in.CatalogErr})
		default:
			why := fmt.Sprintf("expected but absent from the catalog (no %s endpoint)", in.Interface)
			if e.Marker != "" {
				why = fmt.Sprintf("expected (child Service %s exists) but absent from the catalog (no %s endpoint)", e.Marker, in.Interface)
			}
			comps = append(comps, Component{Name: e.Name(), Status: Critical, Reason: why})
		}
	}
	if len(comps) == 0 {
		// Nothing at all could be observed (no catalog, no auth URL, nothing expected).
		why := "nothing to probe"
		if in.CatalogErr != "" {
			why = "catalog unavailable: " + in.CatalogErr
		}
		comps = append(comps, Component{Name: "identity", Status: Unknown, Reason: why})
	}
	return append(comps, Component{Name: ServiceComponent, Status: Worst(comps), Reason: WorstReason})
}

// mergeDuplicates keeps one row per component name (two catalog entries of one type would
// otherwise produce two rows with one record_id, and the table would keep either): the worst.
func mergeDuplicates(in []Component) []Component {
	idx := map[string]int{}
	var out []Component
	for _, c := range in {
		if i, ok := idx[c.Name]; ok {
			if Worse(c.Status, out[i].Status) {
				out[i] = c
			}
			continue
		}
		idx[c.Name] = len(out)
		out = append(out, c)
	}
	return out
}

// Worst is the emitter's consolidation: the worst status of the components (Unknown when
// there are none).
func Worst(comps []Component) string {
	if len(comps) == 0 {
		return Unknown
	}
	w := comps[0].Status
	for _, c := range comps[1:] {
		if Worse(c.Status, w) {
			w = c.Status
		}
	}
	return w
}

// Source is one installation's components, for MergeTenant.
type Source struct {
	// Label names the installation ("<vcluster>/<namespace>").
	Label      string
	Components []Component // without "_service"
}

// MergeTenant consolidates a tenant's installations into one set of components (the table has
// one row per tenant and component, so two installations of one tenant must not overwrite each
// other): per component the worst installation wins, its reason prefixed with its label; then
// "_service". With a single installation the components are returned unchanged.
func MergeTenant(srcs []Source) []Component {
	var comps []Component
	if len(srcs) == 1 {
		comps = append(comps, srcs[0].Components...)
	} else {
		sort.Slice(srcs, func(i, j int) bool { return srcs[i].Label < srcs[j].Label })
		idx := map[string]int{}
		for _, s := range srcs {
			for _, c := range s.Components {
				c.Reason = s.Label + ": " + c.Reason
				if i, ok := idx[c.Name]; ok {
					if Worse(c.Status, comps[i].Status) {
						comps[i] = c
					}
					continue
				}
				idx[c.Name] = len(comps)
				comps = append(comps, c)
			}
		}
	}
	return append(comps, Component{Name: ServiceComponent, Status: Worst(comps), Reason: WorstReason})
}

// WithoutService drops the "_service" row.
func WithoutService(comps []Component) []Component {
	out := make([]Component, 0, len(comps))
	for _, c := range comps {
		if c.Name != ServiceComponent {
			out = append(out, c)
		}
	}
	return out
}
