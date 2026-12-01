package health

import (
	"encoding/json"
	"os"
	"reflect"
	"testing"
	"time"
)

// testdata/upstream_golden.json is what the OpenStack blueprint's contract emitter itself
// (collect_health, run unmodified by hack/health-golden/gen.py with only its network call and
// clock stubbed) wrote for each case. The collector must produce the same rows, field by
// field, for the same catalog and the same answers.
type goldenFile struct {
	Emitter   string `json:"emitter"`
	Now       int64  `json:"now"`
	Org       string `json:"org"`
	Service   string `json:"service"`
	Interval  string `json:"interval"`
	Interface string `json:"interface"`
	Cases     []struct {
		Name    string `json:"name"`
		AuthURL string `json:"auth_url"`
		Catalog []struct {
			Type      string `json:"type"`
			Name      string `json:"name"`
			Endpoints []struct {
				Interface string `json:"interface"`
				URL       string `json:"url"`
			} `json:"endpoints"`
		} `json:"catalog"`
		Outcomes map[string]any `json:"outcomes"`
		Rows     []Record       `json:"rows"`
	} `json:"cases"`
}

func loadGolden(t *testing.T) goldenFile {
	t.Helper()
	b, err := os.ReadFile("testdata/upstream_golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var g goldenFile
	if err := json.Unmarshal(b, &g); err != nil {
		t.Fatal(err)
	}
	if len(g.Cases) == 0 {
		t.Fatal("no golden cases")
	}
	return g
}

// outcomeProbe answers each URL with the case's outcome through the same classification the
// real Prober uses (Classify for an HTTP status, ClassifyError for a transport failure).
func outcomeProbe(t *testing.T, outcomes map[string]any) ProbeFunc {
	return func(u string) (string, string) {
		switch o := outcomes[u].(type) {
		case float64:
			return Classify(int(o))
		case string:
			return ClassifyError(o)
		default:
			t.Errorf("no outcome for %s", u)
			return "", ""
		}
	}
}

func TestRowsMatchTheUpstreamEmitter(t *testing.T) {
	g := loadGolden(t)
	interval, err := time.ParseDuration(g.Interval)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Unix(g.Now, 0).UTC()
	ws := now.Truncate(interval)
	for _, c := range g.Cases {
		t.Run(c.Name, func(t *testing.T) {
			in := Input{Interface: g.Interface, AuthURL: c.AuthURL}
			for _, s := range c.Catalog {
				cs := CatalogService{Type: s.Type, Name: s.Name}
				for _, ep := range s.Endpoints {
					cs.Endpoints = append(cs.Endpoints, Endpoint{Interface: ep.Interface, URL: ep.URL})
				}
				in.Catalog = append(in.Catalog, cs)
			}
			// The emitter stamps tenant "" on health rows; with tenant "" the collector's rows
			// must be the emitter's, byte for byte.
			got := Rows(g.Org, "", g.Service, ws, now, Evaluate(in, outcomeProbe(t, c.Outcomes)))
			if !reflect.DeepEqual(got, c.Rows) {
				gj, _ := json.MarshalIndent(got, "", " ")
				wj, _ := json.MarshalIndent(c.Rows, "", " ")
				t.Fatalf("rows differ from the emitter's\n got: %s\nwant: %s", gj, wj)
			}
			// With the CMP tenant only the tenant and the id it enters change, deterministically.
			alice := Rows(g.Org, "alice", g.Service, ws, now, Evaluate(in, outcomeProbe(t, c.Outcomes)))
			again := Rows(g.Org, "alice", g.Service, ws, now.Add(20*time.Second), Evaluate(in, outcomeProbe(t, c.Outcomes)))
			for i := range alice {
				w := c.Rows[i]
				a := alice[i]
				if a.Tenant != "alice" || a.RecordID == w.RecordID || a.RecordID != RecordID(g.Org, "alice", g.Service, w.Component, ws) ||
					a.RecordID != again[i].RecordID {
					t.Fatalf("tenant row %d: %+v", i, a)
				}
				a.Tenant, a.RecordID = w.Tenant, w.RecordID
				if a != w {
					t.Fatalf("tenant row %d differs beyond tenant/id: %+v vs %+v", i, a, w)
				}
			}
		})
	}
}

func TestGlance300IsOK(t *testing.T) {
	// Glance answers its root with 300 Multiple Choices (the version list): healthy. A 2xx-only
	// rule would report a healthy Glance as down.
	if st, why := Classify(300); st != OK || why != "http 300" {
		t.Fatalf("300: %s %s", st, why)
	}
}

func TestClassifyTable(t *testing.T) {
	for code, want := range map[int]string{200: OK, 204: OK, 300: OK, 302: OK, 399: OK, 400: Warning, 401: OK, 403: OK, 404: Warning,
		405: Warning, 429: Warning, 499: Warning, 500: Critical, 502: Critical, 503: Critical} {
		if st, _ := Classify(code); st != want {
			t.Errorf("%d: %s, want %s", code, st, want)
		}
	}
	for kind, want := range map[string]string{ErrTimeout: Unknown, ErrURL: Critical, ErrRemoteDisconnected: Critical, ErrConnectionReset: Critical} {
		if st, why := ClassifyError(kind); st != want || why != kind {
			t.Errorf("%s: %s %s", kind, st, why)
		}
	}
}
