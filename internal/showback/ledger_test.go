package showback

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

var ts = time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)

func TestRecordIDIsUnchangedWithoutCompositionOrClass(t *testing.T) {
	old := RecordID("host-meter", "o", "t", "bp", "res", "compute.cpu", ts)
	if got := RecordIDFor("host-meter", "o", "t", "bp", "res", "compute.cpu", ts, "", ""); got != old {
		t.Fatalf("an id computed without composition and class changed: %s != %s", got, old)
	}
	if got := RecordIDFor("host-meter", "o", "t", "bp", "res", "compute.cpu", ts, "c1", ""); got == old {
		t.Fatal("a composition id must change the record id")
	}
	if a, b := RecordIDFor("s", "o", "t", "bp", "r", "m", ts, "c1", ""), RecordIDFor("s", "o", "t", "bp", "r", "m", ts, "c2", ""); a == b {
		t.Fatal("two compositions share a record id")
	}
	if a, b := RecordIDFor("s", "o", "t", "bp", "r", "m", ts, "", "a"), RecordIDFor("s", "o", "t", "bp", "r", "m", ts, "", "b"); a == b {
		t.Fatal("two classes share a record id")
	}
}

func TestUsageRecordOmitsNewFieldsWhenEmpty(t *testing.T) {
	b, _ := json.Marshal(UsageRecord{RecordID: "x"})
	for _, k := range []string{"composition_id", "blueprint_version", "class"} {
		if strings.Contains(string(b), k) {
			t.Errorf("%s present in an old-shaped record: %s", k, b)
		}
	}
	b, _ = json.Marshal(UsageRecord{CompositionID: "c", BlueprintVersion: "v1", Class: "k"})
	for _, k := range []string{`"composition_id":"c"`, `"blueprint_version":"v1"`, `"class":"k"`} {
		if !strings.Contains(string(b), k) {
			t.Errorf("%s missing: %s", k, b)
		}
	}
}

func rev(id string) ResourceRevision {
	return ResourceRevision{Tenant: "alice", CompositionID: "c1", ResourceID: id, Type: TypeManagedResource, Blueprint: "bp",
		Attributes: map[string]string{"class": "gold"}, Quantity: 1, Unit: "u", StartedAt: ts, RevisionStart: ts}
}

func TestPostsUseTheContractsBodiesAndPaths(t *testing.T) {
	var gotPath, gotMethod string
	var body map[string]json.RawMessage
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod = r.URL.Path, r.Method
		body = nil
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	ctx := context.Background()

	if err := c.PostResources(ctx, []ResourceRevision{rev("r1")}); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/resources" || gotMethod != "POST" || body["revisions"] == nil {
		t.Errorf("%s %s %v", gotMethod, gotPath, body)
	}
	var revs []map[string]any
	_ = json.Unmarshal(body["revisions"], &revs)
	for _, k := range []string{"tenant", "composition_id", "resource_id", "type", "blueprint", "blueprint_version", "metric", "attributes", "quantity", "unit", "started_at", "revision_start", "ended_at", "ended_estimated"} {
		if _, ok := revs[0][k]; !ok {
			t.Errorf("ResourceRevision lacks %q: %v", k, revs[0])
		}
	}
	if revs[0]["ended_at"] != nil {
		t.Errorf("an open revision must carry ended_at null, got %v", revs[0]["ended_at"])
	}

	if err := c.PostObserved(ctx, []ObservedRow{{Feed: FeedCompute, Tenant: "alice", Metric: "compute.cpu", WindowStart: ts, WindowEnd: ts.Add(5 * time.Minute), Quantity: 1, Unit: "core"}}); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/observed" || body["rows"] == nil {
		t.Errorf("%s %v", gotPath, body)
	}
	if err := c.PostHeartbeat(ctx, Heartbeat{Feed: FeedExternal, Tenant: "alice", ObservedAt: ts, Status: StatusForbiddenKind, Detail: "forbidden reading Repo"}); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/heartbeat" || string(body["status"]) != `"forbidden_kind"` || string(body["feed"]) != `"external"` || body["observed_at"] == nil {
		t.Errorf("%s %v", gotPath, body)
	}
}

func TestPostRefusesWhatShowbackWouldRefuse(t *testing.T) {
	c := &Client{BaseURL: "http://invalid.invalid"}
	bad := rev("r")
	bad.Type = "weird"
	if err := c.PostResources(context.Background(), []ResourceRevision{bad}); err == nil {
		t.Error("an unknown type was sent")
	}
	end := ts.Add(-time.Hour)
	bad = rev("r")
	bad.EndedAt = &end
	if err := c.PostResources(context.Background(), []ResourceRevision{bad}); err == nil {
		t.Error("a revision that ends before it starts was sent")
	}
}

func TestOpenResourcesReadsABareArrayOrAnEnvelope(t *testing.T) {
	for name, payload := range map[string]string{
		"array":     `[{"tenant":"alice","resource_id":"r1","type":"managed-resource","metric":"m","started_at":"2026-12-14T10:00:00Z","revision_start":"2026-12-14T10:00:00Z","ended_at":null}]`,
		"revisions": `{"revisions":[{"tenant":"alice","resource_id":"r1","type":"managed-resource","metric":"m","started_at":"2026-12-14T10:00:00Z","revision_start":"2026-12-14T10:00:00Z","ended_at":null}]}`,
		"resources": `{"resources":[{"tenant":"alice","resource_id":"r1","type":"managed-resource","metric":"m","started_at":"2026-12-14T10:00:00Z","revision_start":"2026-12-14T10:00:00Z","ended_at":null}]}`,
	} {
		var q string
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			q = r.URL.RawQuery
			_, _ = w.Write([]byte(payload))
		}))
		got, err := (&Client{BaseURL: srv.URL}).OpenResources(context.Background(), "alice")
		srv.Close()
		if err != nil || len(got) != 1 || got[0].ResourceID != "r1" || !got[0].Open() {
			t.Errorf("%s: %+v %v", name, got, err)
		}
		if !strings.Contains(q, "tenant=alice") || !strings.Contains(q, "open=true") {
			t.Errorf("%s: query %q", name, q)
		}
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"nothing":1}`)) }))
	defer srv.Close()
	if _, err := (&Client{BaseURL: srv.URL}).OpenResources(context.Background(), "alice"); err == nil {
		t.Error("an answer without revisions was accepted")
	}
}

func TestRefusalsArePermanentAndOutagesAreNot(t *testing.T) {
	for status, permanent := range map[int]bool{400: true, 403: true, 503: false} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "no", status) }))
		err := (&Client{BaseURL: srv.URL}).PostHeartbeat(context.Background(), Heartbeat{Feed: FeedCompute, Tenant: "t", ObservedAt: ts, Status: StatusOK})
		srv.Close()
		var perm *PermanentError
		if errors.As(err, &perm) != permanent || err == nil {
			t.Errorf("HTTP %d: permanent=%v err=%v", status, errors.As(err, &perm), err)
		}
	}
}

func TestPostRosterUsesTheContractsBodyAndPath(t *testing.T) {
	var gotPath, gotMethod, raw string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotPath, gotMethod = r.URL.Path, r.Method
		b := new(strings.Builder)
		_, _ = io.Copy(b, r.Body)
		raw = b.String()
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	if err := c.PostRoster(context.Background(), Roster{ObservedAt: ts, Tenants: []string{"alice", "bob"}}); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/v1/roster" || gotMethod != "POST" || raw != `{"observed_at":"2026-12-14T10:00:00Z","tenants":["alice","bob"]}`+"\n" && raw != `{"observed_at":"2026-12-14T10:00:00Z","tenants":["alice","bob"]}` {
		t.Errorf("%s %s %q", gotMethod, gotPath, raw)
	}
	// an empty roster is sent as [] and never as null (showback refuses a missing list)
	if err := c.PostRoster(context.Background(), Roster{ObservedAt: ts}); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(raw, `"tenants":[]`) {
		t.Errorf("%q", raw)
	}
}
