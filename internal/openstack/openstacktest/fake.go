// Package openstacktest is a fake OpenStack (Keystone, Nova, Cinder, Neutron) that enforces
// roles the way the upstream 2025.1 default policies do (enforce_scope and
// enforce_new_defaults on, OpenStack-Helm's `policy: {}`), for the calls the collector makes.
// See docs/design.md, "The reader's call matrix", for the policy behind every rule here.
//
// Users, role assignments (direct on a project, or inherited from a domain to all its
// projects) and tokens (unscoped or project-scoped) are modelled; admin implies member implies
// reader, as Keystone's default implied roles do.
//
// Every request is routed by path prefix (/keystone, /glance, /nova, /placement, /cinder,
// /neutron), so one listener serves all of them. Glance and Placement only answer their
// unauthenticated version roots (the health probe's GET). Used by the unit tests (httptest) and, as hack/fake-openstack, by
// the kind proof.
package openstacktest

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Project is one Keystone project with its usage.
type Project struct {
	ID, Name   string
	DomainID   string // default "default"
	Tags       []string
	Instances  int
	Cores      int
	RAMMiB     int
	StorageGiB int
	FloatingIP int
	// The single resources behind the totals. The totals are NOT derived from them: a test says both.
	Servers     []Server
	Volumes     []Volume
	Snapshots   []Volume
	FloatingIPs []FloatingIPItem // the first FloatingIP items of the list; the rest have made-up ids and no tags
}

// Server is one Nova server; its name is made up and must never leave the cloud.
type Server struct {
	ID         string
	VCPUs, RAM int
	Metadata   map[string]string
	Tags       []string
	Created    string // default 2026-01-01T00:00:00Z
	Updated    string // default: Created
	// Deleted servers are shown only to who asks for changes, with the time they ended (empty for one that never ran).
	Deleted    bool
	Terminated string
	Actions    []Action
}

// Action is one entry of a server's list of actions.
type Action struct{ Name, Start string }

// Volume is one Cinder volume or snapshot.
type Volume struct {
	ID       string
	Size     int
	Metadata map[string]string
	Created  string // default 2026-01-01T00:00:00.000000
	Updated  string // default null
}

// FloatingIPItem is one Neutron floating IP.
type FloatingIPItem struct {
	ID      string
	Tags    []string
	Created string // default 2026-01-01T00:00:00Z
}

// SecretName is part of every name the fake gives a server, volume or snapshot.
const SecretName = "name-that-stays-in-the-cloud"

func or(v, def string) string {
	if v == "" {
		return def
	}
	return v
}

// page cuts one page of n entries after marker, and says whether more follow.
func page(r *http.Request, ids []string, most int) (from, to int, more bool) {
	limit := most
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 && n < limit {
		limit = n
	}
	if m := r.URL.Query().Get("marker"); m != "" {
		for i, id := range ids {
			if id == m {
				from = i + 1
			}
		}
	}
	to = min(from+limit, len(ids))
	return from, to, to < len(ids)
}

// nextLink is the service's own next link: its address leads nowhere on purpose, a client must not follow it.
func nextLink(more bool) []map[string]any {
	if !more {
		return nil
	}
	return []map[string]any{{"rel": "next", "href": "http://next.example.invalid/never"}}
}

type user struct {
	ID, Name, DomainID, Password string
	Enabled                      bool
}

type token struct {
	userID    string
	projectID string // "" = unscoped
}

// Fake is the server. Zero-valued knobs mean "behave like a healthy installation".
type Fake struct {
	Server   *httptest.Server
	Projects []Project
	VCPUs    int
	MemoryMB int
	PoolsGiB []float64
	Domains  []string

	mu sync.Mutex
	// Fail maps a path prefix (e.g. "/cinder") to an HTTP status to answer instead.
	Fail map[string]int
	// Omit drops a field from Nova limits (e.g. "totalCoresUsed").
	Omit map[string]bool
	// CatalogOverride replaces a service type's internal URL.
	CatalogOverride map[string]string
	// CatalogOmit drops a service type from the catalog (a service deployed but not
	// registered).
	CatalogOmit map[string]bool
	// PageMax is the most entries one page holds (0: 1000). OldCompute answers a server list without the fields of version 2.47.
	PageMax    int
	OldCompute bool
	// Calls counts requests per service prefix.
	Calls map[string]int
	// CatalogHost is the host the catalog advertises; CatalogHosts overrides it per type.
	CatalogHost  string
	CatalogHosts map[string]string
	// Hosts counts requests per Host header.
	Hosts map[string]int
	// Log, when set, receives one audit line per request (user, scope, status).
	Log *log.Logger

	users     map[string]*user // by id
	roles     map[string]string
	direct    map[string]map[string]map[string]bool // user -> project -> role
	inherited map[string]map[string]map[string]bool // user -> domain -> role
	tokens    map[string]token
	// Audit is every request as "<user> <METHOD> <path> <status>".
	Audit []string
}

// Roles are Keystone's three default roles.
var roleIDs = map[string]string{"admin": "role-admin", "member": "role-member", "reader": "role-reader"}

// New returns a fake (not listening) whose admin user (name/password) holds the admin role on
// the project named "admin", like an OpenStack-Helm keystone bootstrap.
func New(adminUser, adminPass string) *Fake {
	f := NewHandlerOnly(adminUser, adminPass)
	f.Server = httptest.NewServer(f)
	return f
}

// NewHandlerOnly returns the fake without starting a server (hack/fake-openstack serves it).
func NewHandlerOnly(adminUser, adminPass string) *Fake {
	f := &Fake{Fail: map[string]int{}, Omit: map[string]bool{}, CatalogOverride: map[string]string{}, CatalogOmit: map[string]bool{},
		Calls: map[string]int{}, CatalogHosts: map[string]string{}, Hosts: map[string]int{},
		Domains: []string{"default"},
		users:   map[string]*user{}, roles: roleIDs,
		direct: map[string]map[string]map[string]bool{}, inherited: map[string]map[string]map[string]bool{},
		tokens: map[string]token{}}
	f.users["u-admin"] = &user{ID: "u-admin", Name: adminUser, DomainID: "default", Password: adminPass, Enabled: true}
	return f
}

// Close stops the server.
func (f *Fake) Close() {
	if f.Server != nil {
		f.Server.Close()
	}
}

// Base is the server URL.
func (f *Fake) Base() string { return f.Server.URL }

func (f *Fake) adminProjectID() string {
	for _, p := range f.Projects {
		if p.Name == "admin" {
			return p.ID
		}
	}
	return ""
}

func (f *Fake) domainOf(p Project) string {
	if p.DomainID == "" {
		return "default"
	}
	return p.DomainID
}

// effectiveRoles: direct on the project, inherited from its domain, plus implied roles.
// The bootstrap admin holds admin on the admin project.
func (f *Fake) effectiveRoles(userID, projectID string) map[string]bool {
	out := map[string]bool{}
	if userID == "u-admin" && projectID != "" && projectID == f.adminProjectID() {
		out["admin"] = true
	}
	for r := range f.direct[userID][projectID] {
		out[r] = true
	}
	for _, p := range f.Projects {
		if p.ID == projectID {
			for r := range f.inherited[userID][f.domainOf(p)] {
				out[r] = true
			}
		}
	}
	if out["admin"] {
		out["member"] = true
	}
	if out["member"] {
		out["reader"] = true
	}
	return out
}

func (f *Fake) catalogBase(t string) string {
	if h, ok := f.CatalogHosts[t]; ok {
		return h
	}
	if f.CatalogHost != "" {
		return f.CatalogHost
	}
	if f.Server != nil {
		return f.Server.URL
	}
	return ""
}

// catalog for a project-scoped token: the Cinder URL carries the scoped project, as
// Keystone substitutes %(project_id)s.
func (f *Fake) catalog(projectID string) []map[string]any {
	ep := func(t, path string) map[string]any {
		url := f.catalogBase(t) + path
		if o, ok := f.CatalogOverride[t]; ok {
			url = o
		}
		return map[string]any{"type": t, "endpoints": []map[string]any{
			{"interface": "internal", "region": "RegionOne", "url": url},
			{"interface": "public", "region": "RegionOne", "url": "https://public.example.invalid" + path},
		}}
	}
	var out []map[string]any
	for _, e := range []struct{ t, path string }{
		{"identity", "/keystone/v3"},
		{"image", "/glance"},
		{"compute", "/nova/v2.1"},
		{"placement", "/placement"},
		{"volumev3", "/cinder/v3/" + projectID},
		{"network", "/neutron"},
	} {
		if !f.CatalogOmit[e.t] {
			out = append(out, ep(e.t, e.path))
		}
	}
	return out
}

// versionRoot answers an unauthenticated GET of an endpoint root the way the real services
// do (what the health probe sees): Keystone /v3 200, Glance / 300 (its version list),
// Placement and Neutron / 200. ok is false for any other request.
func versionRoot(path string) (code int, ok bool) {
	switch strings.TrimSuffix(path, "/") {
	case "/keystone/v3", "/placement", "/neutron":
		return http.StatusOK, true
	case "/glance":
		return http.StatusMultipleChoices, true
	}
	return 0, false
}

type ctx struct {
	tok   token
	user  *user
	roles map[string]bool
}

func (c ctx) admin() bool  { return c.roles["admin"] }
func (c ctx) reader() bool { return c.roles["reader"] }

func (f *Fake) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	rec := &statusRecorder{ResponseWriter: w, code: 200}
	f.mu.Lock()
	defer f.mu.Unlock()
	who := "-"
	defer func() {
		line := fmt.Sprintf("%s %s %s %d", who, r.Method, r.URL.Path, rec.code)
		f.Audit = append(f.Audit, line)
		if f.Log != nil {
			f.Log.Print("AUDIT " + line)
		}
	}()
	f.Hosts[r.Host]++
	for _, svc := range []string{"/keystone", "/nova", "/cinder", "/neutron"} {
		if strings.HasPrefix(r.URL.Path, svc) {
			f.Calls[svc]++
		}
	}
	for prefix, code := range f.Fail {
		if strings.HasPrefix(r.URL.Path, prefix) {
			http.Error(rec, "injected failure", code)
			return
		}
	}
	if r.Method == http.MethodGet && r.Header.Get("X-Auth-Token") == "" {
		if code, ok := versionRoot(r.URL.Path); ok {
			rec.Header().Set("Content-Type", "application/json")
			rec.WriteHeader(code)
			_, _ = io.WriteString(rec, `{"versions":[]}`)
			return
		}
	}
	if r.Method == http.MethodPost && r.URL.Path == "/keystone/v3/auth/tokens" {
		who = f.authenticate(rec, r)
		return
	}
	t, ok := f.tokens[r.Header.Get("X-Auth-Token")]
	if !ok {
		http.Error(rec, `{"error":{"code":401}}`, http.StatusUnauthorized)
		return
	}
	u := f.users[t.userID]
	if u == nil || !u.Enabled {
		http.Error(rec, `{"error":{"code":401}}`, http.StatusUnauthorized)
		return
	}
	c := ctx{tok: t, user: u, roles: f.effectiveRoles(t.userID, t.projectID)}
	who = u.Name
	switch {
	case strings.HasPrefix(r.URL.Path, "/keystone/"):
		f.keystone(rec, r, c)
	case strings.HasPrefix(r.URL.Path, "/nova/"):
		f.nova(rec, r, c)
	case strings.HasPrefix(r.URL.Path, "/cinder/"):
		f.cinder(rec, r, c)
	case strings.HasPrefix(r.URL.Path, "/neutron/"):
		f.neutron(rec, r, c)
	default:
		http.Error(rec, "not found", http.StatusNotFound)
	}
}

func forbidden(w http.ResponseWriter, policy string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusForbidden)
	_ = json.NewEncoder(w).Encode(map[string]any{"error": map[string]any{"code": 403, "message": "Policy doesn't allow " + policy + " to be performed."}})
}

func (f *Fake) authenticate(w http.ResponseWriter, r *http.Request) string {
	var body struct {
		Auth struct {
			Identity struct {
				Password struct {
					User struct {
						Name     string `json:"name"`
						Password string `json:"password"`
						Domain   struct {
							Name string `json:"name"`
							ID   string `json:"id"`
						} `json:"domain"`
					} `json:"user"`
				} `json:"password"`
			} `json:"identity"`
			Scope *struct {
				Project *struct {
					ID     string `json:"id"`
					Name   string `json:"name"`
					Domain struct {
						Name string `json:"name"`
						ID   string `json:"id"`
					} `json:"domain"`
				} `json:"project"`
			} `json:"scope"`
		} `json:"auth"`
	}
	_ = json.NewDecoder(r.Body).Decode(&body)
	pu := body.Auth.Identity.Password.User
	var u *user
	for _, c := range f.users {
		if c.Name == pu.Name && c.Password == pu.Password && c.Enabled {
			u = c
		}
	}
	if u == nil {
		http.Error(w, `{"error":{"code":401,"title":"Unauthorized"}}`, http.StatusUnauthorized)
		return pu.Name
	}
	t := token{userID: u.ID}
	if s := body.Auth.Scope; s != nil && s.Project != nil {
		for _, p := range f.Projects {
			if (s.Project.ID != "" && p.ID == s.Project.ID) || (s.Project.ID == "" && p.Name == s.Project.Name) {
				t.projectID = p.ID
			}
		}
		if t.projectID == "" || len(f.effectiveRoles(u.ID, t.projectID)) == 0 {
			http.Error(w, `{"error":{"code":401,"title":"no role on that project"}}`, http.StatusUnauthorized)
			return u.Name
		}
	}
	id := make([]byte, 12)
	_, _ = rand.Read(id)
	tid := "tok-" + hex.EncodeToString(id)
	f.tokens[tid] = t
	tok := map[string]any{"user": map[string]any{"id": u.ID, "name": u.Name}}
	if t.projectID != "" {
		tok["project"] = map[string]any{"id": t.projectID}
		tok["catalog"] = f.catalog(t.projectID)
		var roles []map[string]string
		for rn := range f.effectiveRoles(u.ID, t.projectID) {
			roles = append(roles, map[string]string{"name": rn, "id": f.roles[rn]})
		}
		tok["roles"] = roles
	}
	w.Header().Set("X-Subject-Token", tid)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	_ = json.NewEncoder(w).Encode(map[string]any{"token": tok})
	return u.Name
}

func (f *Fake) projectJSON(p Project) map[string]any {
	tags := p.Tags
	if tags == nil {
		tags = []string{}
	}
	return map[string]any{"id": p.ID, "name": p.Name, "domain_id": f.domainOf(p), "tags": tags, "enabled": true}
}

func (f *Fake) keystone(w http.ResponseWriter, r *http.Request, c ctx) {
	p := strings.TrimPrefix(r.URL.Path, "/keystone/v3")
	switch {
	// identity:get_auth_projects: '' (any authenticated user).
	case r.Method == http.MethodGet && p == "/auth/projects":
		var out []map[string]any
		for _, pr := range f.Projects {
			if len(f.effectiveRoles(c.user.ID, pr.ID)) > 0 {
				out = append(out, f.projectJSON(pr))
			}
		}
		writeJSON(w, map[string]any{"projects": nonNil(out)})
	// identity:list_projects: admin_required or system reader or domain reader.
	case r.Method == http.MethodGet && p == "/projects":
		if !c.admin() {
			forbidden(w, "identity:list_projects")
			return
		}
		var out []map[string]any
		for _, pr := range f.Projects {
			out = append(out, f.projectJSON(pr))
		}
		writeJSON(w, map[string]any{"projects": nonNil(out)})
	case r.Method == http.MethodGet && p == "/domains":
		if !c.admin() {
			forbidden(w, "identity:list_domains")
			return
		}
		var out []map[string]any
		for _, d := range f.Domains {
			out = append(out, map[string]any{"id": d, "name": d, "enabled": true})
		}
		writeJSON(w, map[string]any{"domains": out})
	case r.Method == http.MethodGet && p == "/roles":
		if !c.admin() {
			forbidden(w, "identity:list_roles")
			return
		}
		var out []map[string]any
		for n, id := range f.roles {
			if q := r.URL.Query().Get("name"); q == "" || q == n {
				out = append(out, map[string]any{"id": id, "name": n})
			}
		}
		writeJSON(w, map[string]any{"roles": nonNil(out)})
	case r.Method == http.MethodGet && p == "/users":
		if !c.admin() {
			forbidden(w, "identity:list_users")
			return
		}
		var out []map[string]any
		for _, u := range f.users {
			if (r.URL.Query().Get("name") == "" || u.Name == r.URL.Query().Get("name")) &&
				(r.URL.Query().Get("domain_id") == "" || u.DomainID == r.URL.Query().Get("domain_id")) {
				out = append(out, map[string]any{"id": u.ID, "name": u.Name, "domain_id": u.DomainID, "enabled": u.Enabled})
			}
		}
		writeJSON(w, map[string]any{"users": nonNil(out)})
	case r.Method == http.MethodPost && p == "/users":
		if !c.admin() {
			forbidden(w, "identity:create_user")
			return
		}
		var body struct {
			User struct {
				Name, Password string
				DomainID       string `json:"domain_id"`
				Enabled        *bool  `json:"enabled"`
			} `json:"user"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		for _, u := range f.users {
			if u.Name == body.User.Name && u.DomainID == body.User.DomainID {
				http.Error(w, `{"error":{"code":409}}`, http.StatusConflict)
				return
			}
		}
		id := "u-" + body.User.Name
		f.users[id] = &user{ID: id, Name: body.User.Name, DomainID: body.User.DomainID, Password: body.User.Password, Enabled: body.User.Enabled == nil || *body.User.Enabled}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_ = json.NewEncoder(w).Encode(map[string]any{"user": map[string]any{"id": id, "name": body.User.Name}})
	case r.Method == http.MethodPatch && strings.HasPrefix(p, "/users/"):
		if !c.admin() {
			forbidden(w, "identity:update_user")
			return
		}
		u := f.users[strings.TrimPrefix(p, "/users/")]
		if u == nil {
			http.Error(w, "no such user", http.StatusNotFound)
			return
		}
		var body struct {
			User struct {
				Password string `json:"password"`
				Enabled  *bool  `json:"enabled"`
			} `json:"user"`
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		if body.User.Password != "" {
			u.Password = body.User.Password
			// Keystone revokes a user's tokens on a password change.
			for k, t := range f.tokens {
				if t.userID == u.ID {
					delete(f.tokens, k)
				}
			}
		}
		if body.User.Enabled != nil {
			u.Enabled = *body.User.Enabled
		}
		writeJSON(w, map[string]any{"user": map[string]any{"id": u.ID, "name": u.Name}})
	// PUT /OS-INHERIT/domains/{d}/users/{u}/roles/{r}/inherited_to_projects (identity:create_grant: admin).
	case r.Method == http.MethodPut && strings.HasPrefix(p, "/OS-INHERIT/domains/"):
		if !c.admin() {
			forbidden(w, "identity:create_grant")
			return
		}
		parts := strings.Split(strings.TrimPrefix(p, "/OS-INHERIT/domains/"), "/")
		if len(parts) != 6 || parts[1] != "users" || parts[3] != "roles" || parts[5] != "inherited_to_projects" {
			http.Error(w, "bad grant path", http.StatusBadRequest)
			return
		}
		role := ""
		for n, id := range f.roles {
			if id == parts[4] {
				role = n
			}
		}
		if role == "" || f.users[parts[2]] == nil {
			http.Error(w, "no such user or role", http.StatusNotFound)
			return
		}
		if f.inherited[parts[2]] == nil {
			f.inherited[parts[2]] = map[string]map[string]bool{}
		}
		if f.inherited[parts[2]][parts[0]] == nil {
			f.inherited[parts[2]][parts[0]] = map[string]bool{}
		}
		f.inherited[parts[2]][parts[0]][role] = true
		w.WriteHeader(http.StatusNoContent)
	default:
		http.Error(w, "not found: "+p, http.StatusNotFound)
	}
}

func (f *Fake) project(id string) *Project {
	for i := range f.Projects {
		if f.Projects[i].ID == id {
			return &f.Projects[i]
		}
	}
	return nil
}

func (f *Fake) nova(w http.ResponseWriter, r *http.Request, c ctx) {
	p := strings.TrimPrefix(r.URL.Path, "/nova/v2.1")
	if c.tok.projectID == "" {
		http.Error(w, "project-scoped token required", http.StatusUnauthorized)
		return
	}
	switch p {
	case "/limits":
		// os_compute_api:limits: @ (own project); :other_project: context_is_admin.
		target := c.tok.projectID
		if q := r.URL.Query().Get("tenant_id"); q != "" && q != c.tok.projectID {
			if !c.admin() {
				forbidden(w, "os_compute_api:limits:other_project")
				return
			}
			target = q
		}
		pr := f.project(target)
		if pr == nil {
			http.Error(w, "no such project", http.StatusNotFound)
			return
		}
		abs := map[string]any{"totalInstancesUsed": pr.Instances, "totalCoresUsed": pr.Cores, "totalRAMUsed": pr.RAMMiB, "maxTotalCores": 20}
		for k := range f.Omit {
			delete(abs, k)
		}
		writeJSON(w, map[string]any{"limits": map[string]any{"absolute": abs, "rate": []any{}}})
	case "/servers/detail":
		// os_compute_api:servers:detail: PROJECT_READER_OR_ADMIN.
		if !c.reader() {
			forbidden(w, "os_compute_api:servers:detail")
			return
		}
		pr := f.project(c.tok.projectID)
		var ids []string
		var servers []Server
		since := r.URL.Query().Get("changes-since")
		for _, s := range pr.Servers {
			if (since == "" && s.Deleted) || (since != "" && or(s.Updated, or(s.Created, "2026-01-01T00:00:00Z")) < since) {
				continue
			}
			servers, ids = append(servers, s), append(ids, s.ID)
		}
		from, to, more := page(r, ids, f.pageMax())
		out := []map[string]any{}
		for _, s := range servers[from:to] {
			md, tg := s.Metadata, s.Tags
			if md == nil {
				md = map[string]string{}
			}
			if tg == nil {
				tg = []string{}
			}
			e := map[string]any{"id": s.ID, "name": SecretName + "-" + s.ID, "created": or(s.Created, "2026-01-01T00:00:00Z"), "metadata": md,
				"flavor": map[string]any{"id": "f1"}, "updated": or(s.Updated, or(s.Created, "2026-01-01T00:00:00Z")), "status": "ACTIVE", "OS-SRV-USG:terminated_at": nil}
			if s.Deleted {
				e["status"] = "DELETED"
				if s.Terminated != "" {
					e["OS-SRV-USG:terminated_at"] = s.Terminated
				}
			}
			if !f.OldCompute && r.Header.Get("OpenStack-API-Version") == "compute 2.47" {
				e["tags"], e["flavor"] = tg, map[string]any{"original_name": "m1", "vcpus": s.VCPUs, "ram": s.RAM, "disk": 1}
			}
			out = append(out, e)
		}
		writeJSON(w, map[string]any{"servers": out, "servers_links": nextLink(more)})
	default:
		id, ok := strings.CutSuffix(strings.TrimPrefix(p, "/servers/"), "/os-instance-actions")
		if !ok {
			http.Error(w, "not found: "+p, http.StatusNotFound)
			return
		}
		// os_compute_api:os-instance-actions:list: PROJECT_READER_OR_ADMIN; deleted servers since 2.21.
		if !c.reader() {
			forbidden(w, "os_compute_api:os-instance-actions:list")
			return
		}
		for _, s := range f.project(c.tok.projectID).Servers {
			if s.ID == id {
				l := []map[string]any{}
				for _, a := range s.Actions {
					l = append(l, map[string]any{"action": a.Name, "start_time": a.Start, "instance_uuid": id})
				}
				writeJSON(w, map[string]any{"instanceActions": l})
				return
			}
		}
		http.Error(w, "no such server", http.StatusNotFound)
	case "/os-hypervisors/statistics":
		// os_compute_api:os-hypervisors:statistics: context_is_admin.
		if !c.admin() {
			forbidden(w, "os_compute_api:os-hypervisors:statistics")
			return
		}
		writeJSON(w, map[string]any{"hypervisor_statistics": map[string]any{"vcpus": f.VCPUs, "memory_mb": f.MemoryMB, "count": 1}})
	}
}

func (f *Fake) cinder(w http.ResponseWriter, r *http.Request, c ctx) {
	rest := strings.TrimPrefix(r.URL.Path, "/cinder/v3/")
	urlProject, sub, _ := strings.Cut(rest, "/")
	if c.tok.projectID == "" || urlProject != c.tok.projectID {
		http.Error(w, "the URL project must be the token's", http.StatusUnauthorized)
		return
	}
	switch {
	case strings.HasPrefix(sub, "os-quota-sets/"):
		// volume_extension:quotas:show: system admin or project reader (of the target).
		target := strings.TrimPrefix(sub, "os-quota-sets/")
		if !(c.admin() || (c.reader() && target == c.tok.projectID)) {
			forbidden(w, "volume_extension:quotas:show")
			return
		}
		pr := f.project(target)
		if pr == nil || r.URL.Query().Get("usage") != "True" {
			http.Error(w, "bad request", http.StatusBadRequest)
			return
		}
		writeJSON(w, map[string]any{"quota_set": map[string]any{"id": pr.ID,
			"gigabytes": map[string]any{"in_use": pr.StorageGiB, "limit": 1000, "reserved": 0}}})
	case sub == "volumes/detail" || sub == "snapshots/detail":
		// volume:get_all and volume:get_all_snapshots: system or project reader.
		if !c.reader() {
			forbidden(w, sub)
			return
		}
		kind, _, _ := strings.Cut(sub, "/")
		list := f.project(c.tok.projectID).Volumes
		if kind == "snapshots" {
			list = f.project(c.tok.projectID).Snapshots
		}
		var ids []string
		for _, v := range list {
			ids = append(ids, v.ID)
		}
		from, to, more := page(r, ids, f.pageMax())
		out := []map[string]any{}
		for _, v := range list[from:to] {
			md := v.Metadata
			if md == nil {
				md = map[string]string{}
			}
			e := map[string]any{"id": v.ID, "name": SecretName + "-" + v.ID, "size": v.Size, "metadata": md, "created_at": or(v.Created, "2026-01-01T00:00:00.000000"), "updated_at": nil}
			if v.Updated != "" {
				e["updated_at"] = v.Updated
			}
			out = append(out, e)
		}
		writeJSON(w, map[string]any{kind: out, kind + "_links": nextLink(more)})
	case sub == "scheduler-stats/get_pools":
		// scheduler_extension:scheduler_stats:get_pools: admin_api.
		if !c.admin() {
			forbidden(w, "scheduler_extension:scheduler_stats:get_pools")
			return
		}
		var pools []map[string]any
		for i, gb := range f.PoolsGiB {
			pools = append(pools, map[string]any{"name": fmt.Sprintf("pool%d", i), "capabilities": map[string]any{"total_capacity_gb": gb}})
		}
		writeJSON(w, map[string]any{"pools": pools})
	default:
		http.Error(w, "not found: "+sub, http.StatusNotFound)
	}
}

func (f *Fake) neutron(w http.ResponseWriter, r *http.Request, c ctx) {
	if strings.TrimPrefix(r.URL.Path, "/neutron") != "/v2.0/floatingips" {
		http.Error(w, "not found", http.StatusNotFound)
		return
	}
	if c.tok.projectID == "" {
		http.Error(w, "project-scoped token required", http.StatusUnauthorized)
		return
	}
	// get_floatingip: admin or project reader; a list returns only what the caller may get.
	want := r.URL.Query().Get("project_id")
	var fl []map[string]any
	for _, pr := range f.Projects {
		if !c.admin() && pr.ID != c.tok.projectID {
			continue
		}
		if want != "" && pr.ID != want {
			continue
		}
		for i := 0; i < pr.FloatingIP; i++ {
			it := FloatingIPItem{ID: fmt.Sprintf("fip-%s-%d", pr.ID, i)}
			if i < len(pr.FloatingIPs) {
				it = pr.FloatingIPs[i]
			}
			tg := it.Tags
			if tg == nil {
				tg = []string{}
			}
			fl = append(fl, map[string]any{"id": it.ID, "project_id": pr.ID, "tenant_id": pr.ID, "tags": tg, "created_at": or(it.Created, "2026-01-01T00:00:00Z")})
		}
	}
	writeJSON(w, map[string]any{"floatingips": nonNil(fl)})
}

func (f *Fake) pageMax() int {
	if f.PageMax > 0 {
		return f.PageMax
	}
	return 1000
}

// SetProject changes a project while the fake is serving.
func (f *Fake) SetProject(id string, change func(*Project)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if p := f.project(id); p != nil {
		change(p)
	}
}

// RemoveProject takes a project away while the fake is serving.
func (f *Fake) RemoveProject(id string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.Projects = slices.DeleteFunc(slices.Clone(f.Projects), func(p Project) bool { return p.ID == id })
}

// SetFail injects a failure for a path prefix (0 clears it).
func (f *Fake) SetFail(prefix string, code int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if code == 0 {
		delete(f.Fail, prefix)
		return
	}
	f.Fail[prefix] = code
}

// CallCount returns the request count for a service prefix.
func (f *Fake) CallCount(prefix string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Calls[prefix]
}

// HostCount returns the request count for a Host header.
func (f *Fake) HostCount(host string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.Hosts[host]
}

// AuditLines returns the audit log matching a substring.
func (f *Fake) AuditLines(sub string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for _, l := range f.Audit {
		if strings.Contains(l, sub) {
			out = append(out, l)
		}
	}
	return out
}

// UserPassword returns a user's current password by name ("" when absent).
func (f *Fake) UserPassword(name string) string {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range f.users {
		if u.Name == name {
			return u.Password
		}
	}
	return ""
}

// SetUserPassword changes a user's password (what a tenant admin could do), revoking tokens.
func (f *Fake) SetUserPassword(name, pw string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range f.users {
		if u.Name == name {
			u.Password = pw
			for k, t := range f.tokens {
				if t.userID == u.ID {
					delete(f.tokens, k)
				}
			}
		}
	}
}

// GrantDirect gives a user a role on one project (what a tenant admin could do).
func (f *Fake) GrantDirect(userName, projectID, role string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, u := range f.users {
		if u.Name == userName {
			if f.direct[u.ID] == nil {
				f.direct[u.ID] = map[string]map[string]bool{}
			}
			if f.direct[u.ID][projectID] == nil {
				f.direct[u.ID][projectID] = map[string]bool{}
			}
			f.direct[u.ID][projectID][role] = true
		}
	}
}

// InheritedGrants lists "<user>:<domain>:<role>" inherited assignments.
func (f *Fake) InheritedGrants() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for uid, ds := range f.inherited {
		for d, rs := range ds {
			for r := range rs {
				out = append(out, f.users[uid].Name+":"+d+":"+r)
			}
		}
	}
	sort.Strings(out)
	return out
}

func nonNil(v []map[string]any) []map[string]any {
	if v == nil {
		return []map[string]any{}
	}
	return v
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

type statusRecorder struct {
	http.ResponseWriter
	code int
}

func (s *statusRecorder) WriteHeader(c int) { s.code = c; s.ResponseWriter.WriteHeader(c) }

var _ io.Writer = (*statusRecorder)(nil)
