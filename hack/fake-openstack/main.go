// fake-openstack serves internal/openstack/openstacktest (a role-enforcing fake Keystone, Nova,
// Cinder and Neutron) inside a kind child for the proof (hack/kind/e2e-kind.sh). Not shipped:
// the release image builds main.go and internal/ only.
//
// Environment:
//
//	OS_USERNAME, OS_PASSWORD  the admin it bootstraps with (from the child's openrc Secret)
//	FAKE_NAMESPACE            the child namespace its Services live in (catalog hosts)
//	FAKE_FAIL                 "/neutron=503,...": a status answered for a path prefix
//	FAKE_CATALOG_OMIT         "image,...": catalog types left out
//	FAKE_DATA                 {"projects":[{id,name,domain,tags,instances,cores,ram,gb,fips,
//	                           servers,volumes,snapshots,floating_ips}],
//	                           "domains":[...],"vcpus":n,"memory_mb":n,"pools_gb":[...]}
//
// Every request is logged as "AUDIT <user> <METHOD> <path> <status>".
package main

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
)

// project is one entry of FAKE_DATA's projects.
type project struct {
	ID, Name, Domain string
	Tags             []string
	Instances        int `json:"instances"`
	Cores            int `json:"cores"`
	RAM              int `json:"ram"`
	GB               int `json:"gb"`
	FIPs             int `json:"fips"`
	// The single resources: {id,vcpus,ram,tags,metadata,created}, {id,size,metadata,created}, {id,tags,created}.
	Servers     []openstacktest.Server         `json:"servers"`
	Volumes     []openstacktest.Volume         `json:"volumes"`
	Snapshots   []openstacktest.Volume         `json:"snapshots"`
	FloatingIPs []openstacktest.FloatingIPItem `json:"floating_ips"`
}

func (p project) fake() openstacktest.Project {
	return openstacktest.Project{ID: p.ID, Name: p.Name, DomainID: p.Domain, Tags: p.Tags,
		Instances: p.Instances, Cores: p.Cores, RAMMiB: p.RAM, StorageGiB: p.GB, FloatingIP: p.FIPs,
		Servers: p.Servers, Volumes: p.Volumes, Snapshots: p.Snapshots, FloatingIPs: p.FloatingIPs}
}

// control changes the fake while it serves, for the proofs (port 8081, never one of the child's Services): POST /fail?prefix=&code=
// (0 clears it), POST /hang?on=true (every request stays without an answer until its caller gives up), POST /remove?id= (a project is gone)
// and POST /project with one project, which replaces the one with its id.
func control(f *openstacktest.Fake, hang *atomic.Bool) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /fail", func(w http.ResponseWriter, r *http.Request) {
		code, err := strconv.Atoi(r.URL.Query().Get("code"))
		if err != nil {
			http.Error(w, "code", http.StatusBadRequest)
			return
		}
		f.SetFail(r.URL.Query().Get("prefix"), code)
	})
	mux.HandleFunc("POST /hang", func(_ http.ResponseWriter, r *http.Request) { hang.Store(r.URL.Query().Get("on") == "true") })
	mux.HandleFunc("POST /remove", func(_ http.ResponseWriter, r *http.Request) { f.RemoveProject(r.URL.Query().Get("id")) })
	mux.HandleFunc("POST /project", func(w http.ResponseWriter, r *http.Request) {
		var p project
		if err := json.NewDecoder(r.Body).Decode(&p); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.SetProject(p.ID, func(cur *openstacktest.Project) { *cur = p.fake() })
	})
	return mux
}

func main() {
	var data struct {
		Projects []project `json:"projects"`
		Domains  []string  `json:"domains"`
		VCPUs    int       `json:"vcpus"`
		MemoryMB int       `json:"memory_mb"`
		PoolsGB  []float64 `json:"pools_gb"`
	}
	if err := json.Unmarshal([]byte(os.Getenv("FAKE_DATA")), &data); err != nil {
		log.Fatalf("FAKE_DATA: %v", err)
	}
	f := openstacktest.NewHandlerOnly(os.Getenv("OS_USERNAME"), os.Getenv("OS_PASSWORD"))
	for _, p := range data.Projects {
		f.Projects = append(f.Projects, p.fake())
	}
	if len(data.Domains) > 0 {
		f.Domains = data.Domains
	}
	f.VCPUs, f.MemoryMB, f.PoolsGiB = data.VCPUs, data.MemoryMB, data.PoolsGB
	ns := os.Getenv("FAKE_NAMESPACE")
	f.CatalogHosts = map[string]string{
		"identity":  "http://keystone-api." + ns + ".svc.cluster.local:5000",
		"compute":   "http://nova-api." + ns + ".svc.cluster.local:8774",
		"volumev3":  "http://cinder-api." + ns + ".svc.cluster.local:8776",
		"network":   "http://neutron-server." + ns + ".svc.cluster.local:9696",
		"image":     "http://glance-api." + ns + ".svc.cluster.local:9292",
		"placement": "http://placement-api." + ns + ".svc.cluster.local:8778",
	}
	// FAKE_FAIL "/neutron=503,/glance=404": answer that status for a path prefix (a broken
	// component). FAKE_CATALOG_OMIT "image,placement": leave those types out of the catalog.
	for _, kv := range strings.Split(os.Getenv("FAKE_FAIL"), ",") {
		if p, c, ok := strings.Cut(strings.TrimSpace(kv), "="); ok {
			code, err := strconv.Atoi(c)
			if err != nil {
				log.Fatalf("FAKE_FAIL %q: %v", kv, err)
			}
			f.Fail[p] = code
		}
	}
	for _, t := range strings.Split(os.Getenv("FAKE_CATALOG_OMIT"), ",") {
		if t = strings.TrimSpace(t); t != "" {
			f.CatalogOmit[t] = true
		}
	}
	f.Log = log.New(os.Stdout, "", log.LstdFlags)
	log.Printf("fake openstack: %d projects, %d domains, admin %q", len(f.Projects), len(f.Domains), os.Getenv("OS_USERNAME"))
	var hang atomic.Bool
	ctl := &http.Server{Addr: ":8081", Handler: control(f, &hang), ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 60 * time.Second}
	go func() { log.Fatal(ctl.ListenAndServe()) }()
	// No write timeout: a hanging answer is what the stand-in is for.
	api := &http.Server{Addr: ":8080", ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 60 * time.Second, Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hang.Load() {
			_, _ = io.Copy(io.Discard, r.Body) // only then the server notices that the caller is gone
			<-r.Context().Done()
			return
		}
		f.ServeHTTP(w, r)
	})}
	log.Fatal(api.ListenAndServe())
}
