package openstack

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/url"
	"sort"
	"strings"
)

// Reader describes the read-only Keystone user the collector bootstraps.
type Reader struct {
	Username string // e.g. krateo-usage-reader
	DomainID string // the domain the user lives in (default)
	Role     string // reader
}

// ErrBootstrap wraps every failure of Bootstrap.
var ErrBootstrap = errors.New("reader bootstrap failed")

// Bootstrap uses an ADMIN credential, once, to make the reader usable with a new password:
//
//  1. find the role (GET /v3/roles?name=reader);
//  2. create the user, or reset its password (and re-enable it) when it exists;
//  3. grant the role on every domain, inherited to all its projects
//     (PUT /v3/OS-INHERIT/domains/{d}/users/{u}/roles/{r}/inherited_to_projects), so it covers
//     every current and future project of every domain that exists now.
//
// The admin token is project-scoped (the openrc's project), as OpenStack-Helm's own ks-user
// jobs use it to create service users. Returns the user id. The password is the caller's and
// is never logged here.
func (c *Client) Bootstrap(ctx context.Context, admin Credentials, rd Reader, password string) (string, error) {
	fail := func(step string, err error) (string, error) {
		return "", fmt.Errorf("%w: %s: %v", ErrBootstrap, step, err)
	}
	authURL, err := c.Map(strings.TrimRight(admin.AuthURL, "/"))
	if err != nil {
		return fail("auth URL", err)
	}
	tok, _, err := c.token(ctx, authURL, admin, &scope{ProjectName: admin.ProjectName, ProjectDomainName: admin.ProjectDomainName})
	if err != nil {
		return fail("admin authentication", err)
	}
	var roles struct {
		Roles []struct{ ID, Name string } `json:"roles"`
	}
	if err := c.getJSON(ctx, authURL+"/roles?name="+url.QueryEscape(rd.Role), tok, &roles); err != nil {
		return fail("find role "+rd.Role, err)
	}
	roleID := ""
	for _, r := range roles.Roles {
		if r.Name == rd.Role {
			roleID = r.ID
		}
	}
	if roleID == "" {
		return fail("find role "+rd.Role, errors.New("role does not exist in this Keystone"))
	}

	var users struct {
		Users []struct{ ID, Name string } `json:"users"`
	}
	if err := c.getJSON(ctx, authURL+"/users?name="+url.QueryEscape(rd.Username)+"&domain_id="+url.QueryEscape(rd.DomainID), tok, &users); err != nil {
		return fail("look up user", err)
	}
	userID := ""
	for _, u := range users.Users {
		if u.Name == rd.Username {
			userID = u.ID
		}
	}
	if userID == "" {
		var out struct {
			User struct{ ID string } `json:"user"`
		}
		body := map[string]any{"user": map[string]any{
			"name": rd.Username, "domain_id": rd.DomainID, "password": password, "enabled": true,
			"description": "Read-only usage reader of the CMP parent's usage collector (cmp-usage-collector).",
		}}
		if err := c.do(ctx, http.MethodPost, authURL+"/users", tok, body, &out); err != nil {
			return fail("create user", err)
		}
		userID = out.User.ID
	} else {
		body := map[string]any{"user": map[string]any{"password": password, "enabled": true}}
		if err := c.do(ctx, http.MethodPatch, authURL+"/users/"+url.PathEscape(userID), tok, body, nil); err != nil {
			return fail("reset password", err)
		}
	}
	if userID == "" {
		return fail("create user", errors.New("Keystone returned no user id"))
	}

	var domains struct {
		Domains []struct{ ID string } `json:"domains"`
	}
	if err := c.getJSON(ctx, authURL+"/domains", tok, &domains); err != nil {
		return fail("list domains", err)
	}
	if len(domains.Domains) == 0 {
		return fail("list domains", errors.New("no domain"))
	}
	for _, d := range domains.Domains {
		p := fmt.Sprintf("%s/OS-INHERIT/domains/%s/users/%s/roles/%s/inherited_to_projects",
			authURL, url.PathEscape(d.ID), url.PathEscape(userID), url.PathEscape(roleID))
		if err := c.do(ctx, http.MethodPut, p, tok, nil, nil); err != nil {
			return fail("grant "+rd.Role+" on domain "+d.ID, err)
		}
	}
	return userID, nil
}

// NewPassword returns a random 40-character alphanumeric password.
func NewPassword() (string, error) {
	const alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, 40)
	for i := range b {
		n, err := rand.Int(rand.Reader, big.NewInt(int64(len(alphabet))))
		if err != nil {
			return "", err
		}
		b[i] = alphabet[n.Int64()]
	}
	return string(b), nil
}

// ProbeCall is one entry of the reader's call matrix.
type ProbeCall struct {
	Name string `json:"name"`
	// Needed: the collection uses it. Expected: allowed under the upstream default policies.
	Needed   bool   `json:"needed"`
	Expected bool   `json:"expectedAllowed"`
	Status   int    `json:"status"` // HTTP status; 0 = not reached
	Allowed  bool   `json:"allowed"`
	Error    string `json:"error,omitempty"`
}

// Probe makes, with the reader credential, every call of the matrix in docs/design.md,
// including the admin-only ones it must NOT be able to make, and records the answers. All are
// reads (GET or token requests). The probe never changes anything.
func (c *Client) Probe(ctx context.Context, cr Credentials) []ProbeCall {
	authURL, err := c.Map(strings.TrimRight(cr.AuthURL, "/"))
	if err != nil {
		return []ProbeCall{{Name: "keystone.auth_unscoped", Needed: true, Expected: true, Error: err.Error()}}
	}
	var out []ProbeCall
	record := func(name string, needed, expected bool, err error) {
		pc := ProbeCall{Name: name, Needed: needed, Expected: expected, Status: http.StatusOK, Allowed: err == nil}
		if err != nil {
			var he *HTTPError
			switch {
			case errors.As(err, &he):
				pc.Status = he.Code
			case errors.Is(err, ErrInvalidCredential):
				pc.Status = http.StatusUnauthorized
			default:
				pc.Status, pc.Error = 0, err.Error()
			}
		}
		out = append(out, pc)
	}
	unscoped, _, err := c.token(ctx, authURL, cr, nil)
	record("keystone.auth_unscoped", true, true, err)
	if err != nil {
		return out
	}
	var projects struct {
		Projects []keystoneProject `json:"projects"`
	}
	err = c.getJSON(ctx, authURL+"/auth/projects", unscoped, &projects)
	record("keystone.auth_projects", true, true, err)
	err = c.getJSON(ctx, authURL+"/projects", unscoped, &struct{}{})
	record("keystone.list_projects", false, false, err)
	if len(projects.Projects) == 0 {
		return out
	}
	sort.Slice(projects.Projects, func(i, j int) bool { return projects.Projects[i].ID < projects.Projects[j].ID })
	own := projects.Projects[0].ID
	other := ""
	if len(projects.Projects) > 1 {
		other = projects.Projects[1].ID
	}
	tok, cat, err := c.token(ctx, authURL, cr, &scope{ProjectID: own})
	record("keystone.auth_project_scoped", true, true, err)
	if err != nil {
		return out
	}
	nova, cinder, neutron := c.endpoints(cat, cr.Region, &Result{}, map[string]bool{})
	if nova != "" {
		record("nova.limits_own_project", true, true, c.getJSON(ctx, nova+"/limits", tok, &struct{}{}))
		if c.Resources != nil {
			record("nova.servers_own_project", true, true, c.getVersioned(ctx, nova+"/servers/detail?limit=1", tok, novaTagsVersion, &struct{}{}))
		}
		if other != "" {
			record("nova.limits_other_project", false, false, c.getJSON(ctx, nova+"/limits?tenant_id="+url.QueryEscape(other), tok, &struct{}{}))
		}
		record("nova.hypervisor_statistics", false, false, c.getJSON(ctx, nova+"/os-hypervisors/statistics", tok, &struct{}{}))
	}
	if cinder != "" {
		record("cinder.quota_usage_own_project", true, true, c.getJSON(ctx, cinder+"/os-quota-sets/"+url.PathEscape(own)+"?usage=True", tok, &struct{}{}))
		if c.Resources != nil {
			record("cinder.volumes_own_project", true, true, c.getJSON(ctx, cinder+"/volumes/detail?limit=1", tok, &struct{}{}))
			record("cinder.snapshots_own_project", true, true, c.getJSON(ctx, cinder+"/snapshots/detail?limit=1", tok, &struct{}{}))
		}
		if other != "" {
			record("cinder.quota_usage_other_project", false, false, c.getJSON(ctx, cinder+"/os-quota-sets/"+url.PathEscape(other)+"?usage=True", tok, &struct{}{}))
		}
		record("cinder.scheduler_pools", false, false, c.getJSON(ctx, cinder+"/scheduler-stats/get_pools?detail=True", tok, &struct{}{}))
	}
	if neutron != "" {
		record("neutron.floatingips_own_project", true, true, c.getJSON(ctx, neutron+"/v2.0/floatingips?project_id="+url.QueryEscape(own), tok, &struct{}{}))
	}
	return out
}
