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
//	FAKE_DATA                 {"projects":[{id,name,domain,tags,instances,cores,ram,gb,fips}],
//	                           "domains":[...],"vcpus":n,"memory_mb":n,"pools_gb":[...]}
//
// Every request is logged as "AUDIT <user> <METHOD> <path> <status>".
package main

import (
	"encoding/json"
	"log"
	"net/http"
	"os"
	"strconv"
	"strings"

	"github.com/krateo-platformops/cmp-usage-collector/internal/openstack/openstacktest"
)

func main() {
	var data struct {
		Projects []struct {
			ID, Name, Domain string
			Tags             []string
			Instances        int `json:"instances"`
			Cores            int `json:"cores"`
			RAM              int `json:"ram"`
			GB               int `json:"gb"`
			FIPs             int `json:"fips"`
		} `json:"projects"`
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
		f.Projects = append(f.Projects, openstacktest.Project{ID: p.ID, Name: p.Name, DomainID: p.Domain, Tags: p.Tags,
			Instances: p.Instances, Cores: p.Cores, RAMMiB: p.RAM, StorageGiB: p.GB, FloatingIP: p.FIPs})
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
	log.Fatal(http.ListenAndServe(":8080", f))
}
