// Package openstack reads one OpenStack installation's usage, with the metric semantics of the
// OpenStack blueprint's contract emitter (krateo-openstack-blueprint
// blueprints/openstack/chart/files/contract-emitter.py, collect_usage, at the version the CMP
// catalog pins), so the CMP price list applies unchanged.
//
// Collection runs with a READ-ONLY credential: a Keystone user holding the default `reader`
// role, inherited onto every project of every domain (see Bootstrap). Under the upstream
// default policies such a user can read each project's own usage with a token scoped to that
// project, and cannot read the installation-level capacity calls, which are admin-only; those
// are reported as Forbidden, never retried with more privilege (docs/design.md, "The reader's
// call matrix").
//
// It differs from the emitter on purpose: a value that was not measured is never a number. A
// missing field or a failed call is a Failure, reported to the caller, and no sample is produced
// for it.
//
// Every URL this package connects to, including the auth URL and every catalog endpoint, goes
// through a Mapper first. The catalog is written by whoever administers the installation (the
// tenant, in a child cluster), so it is untrusted.
package openstack

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
)

// Credentials is an openrc (OS_AUTH_URL, OS_USERNAME, OS_PASSWORD, ...).
type Credentials struct {
	AuthURL        string
	Username       string
	Password       string
	UserDomainName string
	// UserDomainID, when set, identifies the user's domain by id (the reader's), which avoids
	// depending on the domain's display name ("Default" vs "default").
	UserDomainID      string
	ProjectName       string
	ProjectDomainName string
	Region            string
}

// CredentialsFromOpenRC reads the openrc keys, with the emitter's defaults for the optional
// ones. The three required keys missing is an error, never an anonymous attempt.
func CredentialsFromOpenRC(data map[string][]byte) (Credentials, error) {
	get := func(k, def string) string {
		if v, ok := data[k]; ok && len(v) > 0 {
			return strings.TrimSpace(string(v))
		}
		return def
	}
	c := Credentials{
		AuthURL:           get("OS_AUTH_URL", ""),
		Username:          get("OS_USERNAME", ""),
		Password:          get("OS_PASSWORD", ""),
		UserDomainName:    get("OS_USER_DOMAIN_NAME", "default"),
		ProjectName:       get("OS_PROJECT_NAME", "admin"),
		ProjectDomainName: get("OS_PROJECT_DOMAIN_NAME", "default"),
		Region:            get("OS_REGION_NAME", ""),
	}
	var missing []string
	if c.AuthURL == "" {
		missing = append(missing, "OS_AUTH_URL")
	}
	if c.Username == "" {
		missing = append(missing, "OS_USERNAME")
	}
	if c.Password == "" {
		missing = append(missing, "OS_PASSWORD")
	}
	if len(missing) > 0 {
		return Credentials{}, fmt.Errorf("openrc is missing %s", strings.Join(missing, ", "))
	}
	return c, nil
}

// Mapper rewrites a URL the installation advertises into the URL the collector may connect to,
// or refuses it.
type Mapper func(raw string) (string, error)

// Sample is one measured value, before it is stamped with org/tenant/window.
type Sample struct {
	Metric     string
	Unit       string
	ResourceID string
	Quantity   float64
	Tags       map[string]string
	// Project is the Keystone project name of a per-project sample.
	Project string
	// Capacity marks the installation-level rows (vcpu/ram/storage capacity), priced 0.
	Capacity bool
}

// Failure is one part of the installation that could not be measured.
type Failure struct {
	Scope string // e.g. "nova.limits[project-x]", "cinder.quota[web]"
	Err   error
}

func (f Failure) String() string { return f.Scope + ": " + f.Err.Error() }

// Result is what one collection measured.
type Result struct {
	Samples  []Sample
	Failures []Failure
	// Forbidden lists the calls the credential's role does not allow by policy (HTTP 403) that
	// the collection does not need to be complete: the admin-only capacity calls under reader.
	Forbidden []string
	// Absent lists the usage APIs not in the catalog at all.
	Absent []string
	// Projects is how many projects the credential sees.
	Projects int
	// Info is each project's name and tags, by project id.
	Info map[string]ProjectInfo
	// Missing are the parts that could not be measured (each also is a Failure).
	Missing []PartKey
	// Listings are the single resources of each measured part; nil unless Client.Resources is set.
	Listings map[PartKey]Listing
}

// Client reads one installation.
type Client struct {
	HTTP *http.Client
	Map  Mapper
	// Interface selects catalog endpoints: internal (default), public or admin.
	Interface string
	// MaxBody caps every response body read (the server is untrusted).
	MaxBody int64
	// SkipCapacity leaves out the installation-level capacity calls (the hypervisor and pool statistics): a caller that reads only what a
	// project uses, often, does not need them and must not add their load.
	SkipCapacity bool
	// Resources, when set, also lists the servers, volumes, snapshots and floating IPs of every project.
	Resources *ResourceOptions
}

// Errors of authentication.
var (
	// ErrInvalidCredential: Keystone refused the credential (HTTP 401): wrong, rotated or
	// disabled. The one case in which the reader is re-bootstrapped.
	ErrInvalidCredential = errors.New("keystone refused the credential")
	// ErrAuth: authentication could not complete for any other reason (unreachable, 5xx,
	// refused URL). Never a reason to fall back to the admin credential.
	ErrAuth     = errors.New("keystone authentication failed")
	ErrProjects = errors.New("keystone project list failed")
)

// HTTPError is a non-2xx answer.
type HTTPError struct{ Code int }

func (e *HTTPError) Error() string { return fmt.Sprintf("HTTP %d", e.Code) }

// IsForbidden reports a 403 (a policy refusal).
func IsForbidden(err error) bool {
	var he *HTTPError
	return errors.As(err, &he) && he.Code == http.StatusForbidden
}

type catalogEntry struct {
	Type      string `json:"type"`
	Name      string `json:"name"`
	Endpoints []struct {
		Interface string  `json:"interface"`
		Region    *string `json:"region"`
		URL       string  `json:"url"`
	} `json:"endpoints"`
}

type keystoneProject struct {
	ID       string   `json:"id"`
	Name     string   `json:"name"`
	DomainID string   `json:"domain_id"`
	Tags     []string `json:"tags"`
}

type scope struct {
	ProjectID         string
	ProjectName       string
	ProjectDomainName string
}

// Authenticate checks a credential with an unscoped token: nil, ErrInvalidCredential (401), or
// ErrAuth.
func (c *Client) Authenticate(ctx context.Context, cr Credentials) error {
	authURL, err := c.Map(strings.TrimRight(cr.AuthURL, "/"))
	if err != nil {
		return fmt.Errorf("%w: auth URL %q: %v", ErrAuth, cr.AuthURL, err)
	}
	_, _, err = c.token(ctx, authURL, cr, nil)
	return err
}

// Collect reads usage with a reader credential. A non-nil error means nothing was measured.
func (c *Client) Collect(ctx context.Context, cr Credentials) (Result, error) {
	authURL, err := c.Map(strings.TrimRight(cr.AuthURL, "/"))
	if err != nil {
		return Result{}, fmt.Errorf("%w: auth URL %q: %v", ErrAuth, cr.AuthURL, err)
	}
	unscoped, _, err := c.token(ctx, authURL, cr, nil)
	if err != nil {
		return Result{}, err
	}
	// identity:get_auth_projects is allowed to any authenticated user: the projects the user
	// holds a role on, inherited assignments included.
	var projects struct {
		Projects []keystoneProject `json:"projects"`
	}
	if err := c.getJSON(ctx, authURL+"/auth/projects", unscoped, &projects); err != nil {
		return Result{}, fmt.Errorf("%w: %v", ErrProjects, err)
	}
	sort.Slice(projects.Projects, func(i, j int) bool { return projects.Projects[i].ID < projects.Projects[j].ID })

	res := Result{Projects: len(projects.Projects), Info: map[string]ProjectInfo{}}
	if c.Resources != nil {
		res.Listings = map[PartKey]Listing{}
	}
	absent := map[string]bool{}
	var capTok string
	var capCat []catalogEntry

	for _, p := range projects.Projects {
		if p.ID == "" {
			res.Failures = append(res.Failures, Failure{Scope: "keystone.auth_projects", Err: errors.New("project without id")})
			continue
		}
		tags := SplitTags(p.Tags)
		res.Info[p.ID] = ProjectInfo{Name: p.Name, Tags: tags}
		missing := func(service string) { res.Missing = append(res.Missing, PartKey{p.ID, service}) }
		tok, cat, err := c.token(ctx, authURL, cr, &scope{ProjectID: p.ID})
		if err != nil {
			for _, s := range Services {
				missing(s)
			}
			res.Failures = append(res.Failures, Failure{Scope: "keystone.token[" + p.Name + "]", Err: err})
			continue
		}
		if capTok == "" {
			capTok, capCat = tok, cat
		}
		add := func(metric, unit string, q float64) {
			res.Samples = append(res.Samples, Sample{Metric: metric, Unit: unit, ResourceID: p.ID, Project: p.Name, Quantity: q, Tags: tags})
		}
		gone := map[string]bool{}
		nova, cinder, neutron := c.endpoints(cat, cr.Region, &res, gone)
		for k := range gone {
			absent[k] = true
		}
		// A service that is in the catalog at an address that is refused was not measured; one that is not in it has nothing to measure.
		for _, e := range []struct{ url, name, service string }{{nova, "compute", ServiceCompute}, {cinder, "volumev3", ServiceVolume}, {neutron, "network", ServiceNetwork}} {
			if e.url == "" && !gone[e.name] {
				missing(e.service)
			}
		}

		if nova != "" {
			var out struct {
				Limits struct {
					Absolute map[string]json.RawMessage `json:"absolute"`
				} `json:"limits"`
			}
			scope := "nova.limits[" + p.Name + "]"
			// os_compute_api:limits ('@'): the token's own project.
			if err := c.getJSON(ctx, nova+"/limits", tok, &out); err != nil {
				missing(ServiceCompute)
				res.Failures = append(res.Failures, Failure{Scope: scope, Err: err})
			} else if vals, err := numbers(out.Limits.Absolute, "totalInstancesUsed", "totalCoresUsed", "totalRAMUsed"); err != nil {
				missing(ServiceCompute)
				res.Failures = append(res.Failures, Failure{Scope: scope, Err: err})
			} else {
				add("instances.count", "count", vals[0])
				add("vcpu.used", "cores", vals[1])
				add("ram.used", "MiB", vals[2])
				if c.Resources != nil {
					res.Listings[PartKey{p.ID, ServiceCompute}] = c.listServers(ctx, nova, tok, p.ID)
				}
			}
		}
		if cinder != "" {
			var out struct {
				QuotaSet map[string]json.RawMessage `json:"quota_set"`
			}
			scope := "cinder.quota[" + p.Name + "]"
			if err := c.getJSON(ctx, cinder+"/os-quota-sets/"+url.PathEscape(p.ID)+"?usage=True", tok, &out); err != nil {
				missing(ServiceVolume)
				res.Failures = append(res.Failures, Failure{Scope: scope, Err: err})
			} else {
				var gb map[string]json.RawMessage
				if raw, ok := out.QuotaSet["gigabytes"]; !ok || json.Unmarshal(raw, &gb) != nil {
					missing(ServiceVolume)
					res.Failures = append(res.Failures, Failure{Scope: scope, Err: errors.New("quota_set.gigabytes is not a usage object (usage=True not honoured?)")})
				} else if vals, err := numbers(gb, "in_use"); err != nil {
					missing(ServiceVolume)
					res.Failures = append(res.Failures, Failure{Scope: scope, Err: err})
				} else {
					add("storage.used", "GiB", vals[0])
					if c.Resources != nil {
						res.Listings[PartKey{p.ID, ServiceVolume}] = c.listVolumes(ctx, cinder, tok, p.ID)
					}
				}
			}
		}
		if neutron != "" {
			var out struct {
				FloatingIPs []floatingIP `json:"floatingips"`
			}
			if err := c.getJSON(ctx, neutron+"/v2.0/floatingips?project_id="+url.QueryEscape(p.ID), tok, &out); err != nil {
				missing(ServiceNetwork)
				res.Failures = append(res.Failures, Failure{Scope: "neutron.floatingips[" + p.Name + "]", Err: err})
			} else {
				var own []floatingIP
				for _, f := range out.FloatingIPs {
					if f.ProjectID == p.ID || (f.ProjectID == "" && f.TenantID == p.ID) {
						own = append(own, f)
					}
				}
				// Neutron answered, so 0 is a measurement.
				add("floating_ips.count", "count", float64(len(own)))
				if c.Resources != nil {
					res.Listings[PartKey{p.ID, ServiceNetwork}] = c.listFloatingIPs(own, p.ID)
				}
			}
		}
	}
	for k := range absent {
		res.Absent = append(res.Absent, k)
	}
	sort.Strings(res.Absent)

	// Installation-level capacity: admin-only under the default policies. A 403 is expected for
	// a reader and is reported as Forbidden, never escalated.
	if capTok != "" && !c.SkipCapacity {
		nova, cinder, _ := c.endpoints(capCat, cr.Region, &Result{}, map[string]bool{})
		if nova != "" {
			var out struct {
				Stats map[string]json.RawMessage `json:"hypervisor_statistics"`
			}
			if err := c.getJSON(ctx, nova+"/os-hypervisors/statistics", capTok, &out); err != nil {
				if IsForbidden(err) {
					res.Forbidden = append(res.Forbidden, "nova.hypervisor_statistics")
				} else {
					res.Failures = append(res.Failures, Failure{Scope: "nova.hypervisor_statistics", Err: err})
				}
			} else if vals, err := numbers(out.Stats, "vcpus", "memory_mb"); err != nil {
				res.Failures = append(res.Failures, Failure{Scope: "nova.hypervisor_statistics", Err: err})
			} else {
				res.Samples = append(res.Samples,
					Sample{Metric: "vcpu.capacity", Unit: "cores", ResourceID: "hypervisors", Quantity: vals[0], Capacity: true},
					Sample{Metric: "ram.capacity", Unit: "MiB", ResourceID: "hypervisors", Quantity: vals[1], Capacity: true})
			}
		}
		if cinder != "" {
			var out struct {
				Pools []struct {
					Capabilities map[string]json.RawMessage `json:"capabilities"`
				} `json:"pools"`
			}
			if err := c.getJSON(ctx, cinder+"/scheduler-stats/get_pools?detail=True", capTok, &out); err != nil {
				if IsForbidden(err) {
					res.Forbidden = append(res.Forbidden, "cinder.pools")
				} else {
					res.Failures = append(res.Failures, Failure{Scope: "cinder.pools", Err: err})
				}
			} else if len(out.Pools) > 0 {
				total := 0.0
				var bad error
				for i, p := range out.Pools {
					v, err := numbers(p.Capabilities, "total_capacity_gb")
					if err != nil {
						bad = fmt.Errorf("pool %d: %w", i, err)
						break
					}
					total += v[0]
				}
				if bad != nil {
					res.Failures = append(res.Failures, Failure{Scope: "cinder.pools", Err: bad})
				} else {
					res.Samples = append(res.Samples, Sample{Metric: "storage.capacity", Unit: "GiB", ResourceID: "cinder-pools", Quantity: total, Capacity: true})
				}
			}
		}
	}
	return res, nil
}

// CatalogEndpoint is one endpoint of a catalog service, as Keystone lists it (unmapped).
type CatalogEndpoint struct {
	Interface string
	Region    string
	URL       string
}

// CatalogService is one catalog entry, as Keystone lists it (unmapped: the URLs are the
// installation's, to be mapped before any connection).
type CatalogService struct {
	Type      string
	Name      string
	Endpoints []CatalogEndpoint
}

// ErrNoProject: the credential sees no project, so no project-scoped token (and no catalog).
var ErrNoProject = errors.New("the credential holds a role on no project")

// Catalog returns the service catalog of a project-scoped token of the credential (the first
// project it holds a role on, by id): what the health evaluation probes. Three calls: an
// unscoped token, /auth/projects, a scoped token.
func (c *Client) Catalog(ctx context.Context, cr Credentials) ([]CatalogService, error) {
	authURL, err := c.Map(strings.TrimRight(cr.AuthURL, "/"))
	if err != nil {
		return nil, fmt.Errorf("%w: auth URL %q: %v", ErrAuth, cr.AuthURL, err)
	}
	unscoped, _, err := c.token(ctx, authURL, cr, nil)
	if err != nil {
		return nil, err
	}
	var projects struct {
		Projects []keystoneProject `json:"projects"`
	}
	if err := c.getJSON(ctx, authURL+"/auth/projects", unscoped, &projects); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrProjects, err)
	}
	pid := ""
	for _, p := range projects.Projects {
		if p.ID != "" && (pid == "" || p.ID < pid) {
			pid = p.ID
		}
	}
	if pid == "" {
		return nil, ErrNoProject
	}
	_, cat, err := c.token(ctx, authURL, cr, &scope{ProjectID: pid})
	if err != nil {
		return nil, err
	}
	out := make([]CatalogService, 0, len(cat))
	for _, s := range cat {
		cs := CatalogService{Type: s.Type, Name: s.Name}
		for _, ep := range s.Endpoints {
			e := CatalogEndpoint{Interface: ep.Interface, URL: ep.URL}
			if ep.Region != nil {
				e.Region = *ep.Region
			}
			cs.Endpoints = append(cs.Endpoints, e)
		}
		out = append(out, cs)
	}
	return out, nil
}

// endpoints maps the compute, volume and network endpoints of a catalog. A refused URL is a
// Failure (and the service is skipped); a service not in the catalog is Absent.
func (c *Client) endpoints(cat []catalogEntry, region string, res *Result, absent map[string]bool) (nova, cinder, neutron string) {
	pick := func(name string, types ...string) string {
		for _, t := range types {
			raw := c.endpointURL(cat, t, region)
			if raw == "" {
				continue
			}
			u, err := c.Map(raw)
			if err != nil {
				res.Failures = append(res.Failures, Failure{Scope: "catalog." + t, Err: err})
				return ""
			}
			return u
		}
		absent[name] = true
		return ""
	}
	return pick("compute", "compute"), pick("volumev3", "volumev3", "block-storage"), pick("network", "network")
}

// SplitTags is the emitter's split_tags: "key:value" project tags; a bare tag becomes {tag: ""}.
func SplitTags(raw []string) map[string]string {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]string, len(raw))
	for _, t := range raw {
		k, v, _ := strings.Cut(t, ":")
		out[k] = v
	}
	return out
}

// numbers reads numeric fields; a missing, null, negative or non-numeric field is an error.
func numbers(m map[string]json.RawMessage, keys ...string) ([]float64, error) {
	out := make([]float64, len(keys))
	for i, k := range keys {
		raw, ok := m[k]
		if !ok {
			return nil, fmt.Errorf("field %s missing", k)
		}
		var f float64
		if err := json.Unmarshal(raw, &f); err != nil {
			return nil, fmt.Errorf("field %s is not a number: %s", k, truncate(string(raw), 40))
		}
		if f < 0 {
			return nil, fmt.Errorf("field %s is negative (%v)", k, f)
		}
		out[i] = f
	}
	return out, nil
}

func (c *Client) endpointURL(catalog []catalogEntry, svcType, region string) string {
	iface := c.Interface
	if iface == "" {
		iface = "internal"
	}
	for _, s := range catalog {
		if s.Type != svcType {
			continue
		}
		for _, ep := range s.Endpoints {
			if ep.Interface != iface {
				continue
			}
			if region != "" && ep.Region != nil && *ep.Region != region {
				continue
			}
			return strings.TrimRight(ep.URL, "/")
		}
	}
	return ""
}

// token authenticates with a password; sc nil = unscoped. 401 is ErrInvalidCredential.
func (c *Client) token(ctx context.Context, authURL string, cr Credentials, sc *scope) (string, []catalogEntry, error) {
	domain := map[string]string{"name": cr.UserDomainName}
	if cr.UserDomainID != "" {
		domain = map[string]string{"id": cr.UserDomainID}
	}
	auth := map[string]any{
		"identity": map[string]any{
			"methods": []string{"password"},
			"password": map[string]any{"user": map[string]any{
				"name": cr.Username, "domain": domain, "password": cr.Password,
			}},
		},
	}
	if sc != nil {
		if sc.ProjectID != "" {
			auth["scope"] = map[string]any{"project": map[string]string{"id": sc.ProjectID}}
		} else {
			auth["scope"] = map[string]any{"project": map[string]any{"name": sc.ProjectName, "domain": map[string]string{"name": sc.ProjectDomainName}}}
		}
	}
	b, _ := json.Marshal(map[string]any{"auth": auth})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, authURL+"/auth/tokens", bytes.NewReader(b))
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrAuth, err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http().Do(req)
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrAuth, err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody()))
	if err != nil {
		return "", nil, fmt.Errorf("%w: %v", ErrAuth, err)
	}
	if resp.StatusCode == http.StatusUnauthorized {
		return "", nil, ErrInvalidCredential
	}
	if resp.StatusCode != http.StatusCreated && resp.StatusCode != http.StatusOK {
		return "", nil, fmt.Errorf("%w: HTTP %d", ErrAuth, resp.StatusCode)
	}
	tok := resp.Header.Get("X-Subject-Token")
	if tok == "" {
		return "", nil, fmt.Errorf("%w: no X-Subject-Token in the response", ErrAuth)
	}
	var out struct {
		Token struct {
			Catalog []catalogEntry `json:"catalog"`
		} `json:"token"`
	}
	if err := json.Unmarshal(raw, &out); err != nil {
		return "", nil, fmt.Errorf("%w: token body: %v", ErrAuth, err)
	}
	return tok, out.Token.Catalog, nil
}

func (c *Client) do(ctx context.Context, method, url, token string, body any, v any) error {
	return c.doWith(ctx, method, url, token, nil, body, v)
}

func (c *Client) doWith(ctx context.Context, method, url, token string, headers map[string]string, body any, v any) error {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, url, rd)
	if err != nil {
		return err
	}
	req.Header.Set("X-Auth-Token", token)
	req.Header.Set("Accept", "application/json")
	for k, h := range headers {
		req.Header.Set(k, h)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody()))
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return &HTTPError{Code: resp.StatusCode}
	}
	if v != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, v); err != nil {
			return fmt.Errorf("decode: %w", err)
		}
	}
	return nil
}

func (c *Client) getJSON(ctx context.Context, url, token string, v any) error {
	return c.do(ctx, http.MethodGet, url, token, nil, v)
}

func (c *Client) http() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return http.DefaultClient
}

func (c *Client) maxBody() int64 {
	if c.MaxBody > 0 {
		return c.MaxBody
	}
	return 8 << 20
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
