package showback

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Golden vectors computed with an independent implementation of showback's deterministicID
// (source, org, tenant, blueprint, resourceId, metric, windowStart), sha256 over NUL-terminated
// parts, first 32 hex characters, window start as UTC RFC3339Nano.
func TestRecordIDMatchesShowback(t *testing.T) {
	cases := []struct {
		source, org, tenant, blueprint, resource, metric, window, want string
	}{
		{"cmp-usage-collector", "org-a", "tenant-1", "compute", "vm-42", "cpu_core_hours", "2026-01-10T10:00:00Z", "c446378250b4c64b169a6ce21a7be719"},
		{"host-meter", "org-a", "tenant-1", "compute", "vm-42", "cpu_core_hours", "2026-01-10T10:00:00Z", "11fbf2cc76396f6f14bb9b0b027e5016"},
		{"cmp-usage-collector", "default", "alice", "openstack", "p-1", "vcpu.used", "2026-11-01T10:05:00.123456789Z", "26d7c9e9834fb71f73e25d09da1d8a9e"},
		{"adapter", "default", "alice", "openstack", "p-1", "vcpu.used", "2026-11-01T10:05:00.123456789Z", "43e8ac13927a768904a6670c2e649809"},
		// An empty source hashes as showback's default source.
		{"", "default", "alice", "openstack", "p-1", "vcpu.used", "2026-11-01T10:05:00.123456789Z", "43e8ac13927a768904a6670c2e649809"},
	}
	for _, c := range cases {
		ws, err := time.Parse(time.RFC3339Nano, c.window)
		if err != nil {
			t.Fatal(err)
		}
		if got := RecordID(c.source, c.org, c.tenant, c.blueprint, c.resource, c.metric, ws); got != c.want {
			t.Errorf("RecordID(%s,%s,...) = %s, want %s", c.source, c.org, got, c.want)
		}
		// Same instant in another zone: showback renders the window in UTC before hashing.
		if got := RecordID(c.source, c.org, c.tenant, c.blueprint, c.resource, c.metric, ws.In(time.FixedZone("x", 3600))); got != c.want {
			t.Errorf("RecordID not zone independent: %s", got)
		}
	}
}

func TestRecordIDSeparatesSources(t *testing.T) {
	ws := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	if RecordID("cmp-usage-collector", "o", "t", "b", "r", "m", ws) == RecordID("host-meter", "o", "t", "b", "r", "m", ws) {
		t.Error("two sources share an id")
	}
}

func TestRecordIDSeparatesTenants(t *testing.T) {
	ws := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	if RecordID("x", "o", "alice", "s", "r", "m", ws) == RecordID("x", "o", "bob", "s", "r", "m", ws) {
		t.Fatal("two tenants share a record id")
	}
	// NUL separation: "ab"+"c" must differ from "a"+"bc".
	if RecordID("x", "o", "ab", "c", "r", "m", ws) == RecordID("x", "o", "a", "bc", "r", "m", ws) {
		t.Fatal("part boundaries are not separated")
	}
}

func record() UsageRecord {
	ws := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	return UsageRecord{
		RecordID: RecordID("cmp-usage-collector", "default", "alice", "openstack", "p", "vcpu.used", ws),
		Org:      "default", Tenant: "alice", Blueprint: "openstack", ResourceID: "p",
		Metric: "vcpu.used", Quantity: 2, Unit: "cores",
		WindowStart: ws, WindowEnd: ws.Add(5 * time.Minute), Source: "cmp-usage-collector",
	}
}

// The fake decodes strictly, exactly like showback's handler, so a field name drift between
// this struct and showback's fails here.
func strictShowback(t *testing.T, got *[]UsageRecord, status int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/usage" {
			http.Error(w, "wrong route", http.StatusNotFound)
			return
		}
		b, _ := io.ReadAll(r.Body)
		dec := json.NewDecoder(bytes.NewReader(b))
		dec.DisallowUnknownFields()
		var recs []UsageRecord
		if err := dec.Decode(&recs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		*got = append(*got, recs...)
		w.WriteHeader(status)
	}))
}

func TestPostSendsStrictArray(t *testing.T) {
	var got []UsageRecord
	srv := strictShowback(t, &got, http.StatusAccepted)
	defer srv.Close()
	c := &Client{BaseURL: srv.URL + "/"}
	if err := c.Post(context.Background(), []UsageRecord{record()}); err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Tenant != "alice" || got[0].RecordID == "" {
		t.Fatalf("unexpected payload: %+v", got)
	}
}

func TestPostRefusesInvalidBeforeSending(t *testing.T) {
	var got []UsageRecord
	srv := strictShowback(t, &got, http.StatusAccepted)
	defer srv.Close()
	r := record()
	r.Tenant = ""
	if err := (&Client{BaseURL: srv.URL}).Post(context.Background(), []UsageRecord{r}); err == nil {
		t.Fatal("a record without tenant was sent")
	}
	if len(got) != 0 {
		t.Fatal("invalid record reached showback")
	}
}

func TestPost4xxIsPermanent(t *testing.T) {
	var got []UsageRecord
	srv := strictShowback(t, &got, http.StatusBadRequest)
	defer srv.Close()
	err := (&Client{BaseURL: srv.URL}).Post(context.Background(), []UsageRecord{record()})
	var pe *PermanentError
	if !errors.As(err, &pe) || pe.Status != http.StatusBadRequest {
		t.Fatalf("want PermanentError 400, got %v", err)
	}
}

func TestPost5xxIsRetryable(t *testing.T) {
	var got []UsageRecord
	srv := strictShowback(t, &got, http.StatusInternalServerError)
	defer srv.Close()
	err := (&Client{BaseURL: srv.URL}).Post(context.Background(), []UsageRecord{record()})
	var pe *PermanentError
	if err == nil || errors.As(err, &pe) {
		t.Fatalf("want retryable error, got %v", err)
	}
}

func TestPostSendsTheTokenReadFreshEveryTime(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	file := filepath.Join(t.TempDir(), "token")
	c := &Client{BaseURL: srv.URL, TokenFile: file}

	if err := os.WriteFile(file, []byte("first-tok\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.Post(context.Background(), []UsageRecord{record()}); err != nil {
		t.Fatal(err)
	}
	// The kubelet rotates the file in place: the next request must carry the new value.
	if err := os.WriteFile(file, []byte("second-tok"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.Post(context.Background(), []UsageRecord{record()}); err != nil {
		t.Fatal(err)
	}
	if len(seen) != 2 || seen[0] != "Bearer first-tok" || seen[1] != "Bearer second-tok" {
		t.Errorf("Authorization headers: %q", seen)
	}
}

func TestPostWithoutATokenFileSendsNoAuthorization(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if h := r.Header.Get("Authorization"); h != "" {
			t.Errorf("unexpected Authorization %q", h)
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	if err := (&Client{BaseURL: srv.URL}).Post(context.Background(), []UsageRecord{record()}); err != nil {
		t.Fatal(err)
	}
}

// A missing or empty token file is retried, not counted as a permanent refusal, and nothing is sent.
func TestPostMissingOrEmptyTokenFileIsRetryableAndSendsNothing(t *testing.T) {
	hit := false
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { hit = true }))
	defer srv.Close()
	file := filepath.Join(t.TempDir(), "token")
	c := &Client{BaseURL: srv.URL, TokenFile: file}

	err := c.Post(context.Background(), []UsageRecord{record()})
	var perm *PermanentError
	if err == nil || errors.As(err, &perm) {
		t.Fatalf("missing file: %v", err)
	}
	if err := os.WriteFile(file, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err = c.Post(context.Background(), []UsageRecord{record()}); err == nil || errors.As(err, &perm) {
		t.Fatalf("empty file: %v", err)
	}
	if hit {
		t.Error("a request was sent without a token")
	}
}

func TestPost401And403ArePermanentAndNeverEchoTheToken(t *testing.T) {
	for _, code := range []int{401, 403} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, `{"error":"nope"}`, code)
		}))
		file := filepath.Join(t.TempDir(), "token")
		_ = os.WriteFile(file, []byte("SECRET-TOK"), 0o600)
		err := (&Client{BaseURL: srv.URL, TokenFile: file}).Post(context.Background(), []UsageRecord{record()})
		srv.Close()
		var perm *PermanentError
		if !errors.As(err, &perm) || perm.Status != code {
			t.Errorf("%d: %v", code, err)
		}
		if err != nil && strings.Contains(err.Error(), "SECRET-TOK") {
			t.Error("the token is in the error")
		}
	}
}

// The id of a piece that starts with its window is the id of the window, with or without composition and class: data written by one
// process end to end is unchanged. Any later piece has its own id, and the same piece always has the same one.
func TestRecordIDForPieceKeepsTodaysIDForTheWholeWindow(t *testing.T) {
	ws := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	for _, c := range []struct{ comp, class string }{{"", ""}, {"c1", ""}, {"c1", "large"}, {"", "large"}} {
		if a, b := RecordIDFor("host-meter", "o", "t", "bp", "r", "compute.cpu", ws, c.comp, c.class), RecordIDForPiece("host-meter", "o", "t", "bp", "r", "compute.cpu", ws, ws, c.comp, c.class); a != b {
			t.Errorf("%+v: the whole window changed id: %s != %s", c, a, b)
		}
		p1 := RecordIDForPiece("host-meter", "o", "t", "bp", "r", "compute.cpu", ws, ws.Add(2*time.Minute), c.comp, c.class)
		p2 := RecordIDForPiece("host-meter", "o", "t", "bp", "r", "compute.cpu", ws, ws.Add(2*time.Minute+8*time.Second), c.comp, c.class)
		whole := RecordIDFor("host-meter", "o", "t", "bp", "r", "compute.cpu", ws, c.comp, c.class)
		if p1 == whole || p2 == whole || p1 == p2 {
			t.Errorf("%+v: pieces collide: %s %s %s", c, whole, p1, p2)
		}
		if again := RecordIDForPiece("host-meter", "o", "t", "bp", "r", "compute.cpu", ws, ws.Add(2*time.Minute), c.comp, c.class); again != p1 {
			t.Errorf("%+v: a piece does not have a stable id", c)
		}
	}
}

func TestCheckUsagePiecesTellsBelowFloorFromUnknown(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		body   string
		below  bool
		err    bool
	}{
		{"announced", 200, `{"usagePieces":true}`, false, false},
		{"older showback", 404, `404 page not found`, true, true},
		{"announced false", 200, `{"usagePieces":false}`, true, true},
		{"no field", 200, `{}`, true, true},
		{"showback down", 503, `starting`, false, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/v1/capabilities" || r.Method != "GET" {
				t.Errorf("%s: %s %s", c.name, r.Method, r.URL.Path)
			}
			w.WriteHeader(c.status)
			_, _ = w.Write([]byte(c.body))
		}))
		err := (&Client{BaseURL: srv.URL, HTTP: srv.Client()}).CheckUsagePieces(context.Background())
		srv.Close()
		var below *BelowFloorError
		if got := errors.As(err, &below); got != c.below || (err != nil) != c.err {
			t.Errorf("%s: below=%v err=%v, want below=%v err=%v", c.name, got, err, c.below, c.err)
		}
	}
	// Unreachable proves nothing either.
	if err := (&Client{BaseURL: "http://127.0.0.1:1"}).CheckUsagePieces(context.Background()); err == nil || errors.As(err, new(*BelowFloorError)) {
		t.Errorf("unreachable: %v", err)
	}
}

func TestCheckUsageSamplesTellsBelowFloorFromUnknown(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		body   string
		below  bool
		err    bool
	}{
		{"announced", 200, `{"usagePieces":true,"usageSamples":true}`, false, false},
		{"older showback", 404, `404 page not found`, true, true},
		{"samples off", 200, `{"usagePieces":true,"usageSamples":false}`, true, true},
		{"no field", 200, `{"usagePieces":true}`, true, true},
		{"showback down", 503, `starting`, false, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(c.status)
			_, _ = w.Write([]byte(c.body))
		}))
		err := (&Client{BaseURL: srv.URL, HTTP: srv.Client()}).CheckUsageSamples(context.Background())
		srv.Close()
		var below *SamplesBelowFloorError
		if got := errors.As(err, &below); got != c.below || (err != nil) != c.err {
			t.Errorf("%s: below=%v err=%v, want below=%v err=%v", c.name, got, err, c.below, c.err)
		}
	}
}

func TestPostSamplesShape(t *testing.T) {
	var path string
	var body map[string][]map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		_ = json.NewDecoder(r.Body).Decode(&body)
		w.WriteHeader(http.StatusAccepted)
	}))
	defer srv.Close()
	c := &Client{BaseURL: srv.URL}
	if err := c.PostSamples(context.Background(), nil); err != nil || path != "" {
		t.Fatalf("an empty batch is not posted: %v %q", err, path)
	}
	ts := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	if err := c.PostSamples(context.Background(), []SampleRow{{Feed: FeedCompute, Tenant: "alice", Metric: "compute.cpu", Unit: "core", Minute: ts, Quantity: 1.5, Source: "host-meter"}}); err != nil {
		t.Fatal(err)
	}
	row := body["rows"][0]
	if path != "/v1/samples" || row["feed"] != "compute" || row["tenant"] != "alice" || row["minute"] != "2026-12-01T10:00:00Z" || row["quantity"] != 1.5 || row["source"] != "host-meter" {
		t.Errorf("%s %v", path, row)
	}
	if _, ok := row["composition_id"]; ok {
		t.Error("an empty composition_id is sent (it means the tenant total and is omitted)")
	}
}

// The chart's `krateo.io/requires-showback` annotation (read by the installer) and the floor the process enforces at start are one
// number: raising either without the other would let a pin through that the pod then refuses, or refuse one that would run.
func TestChartFloorMatchesTheStartupCheck(t *testing.T) {
	b, err := os.ReadFile("../../helm/cmp-usage-collector/Chart.yaml")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`(?m)^\s+krateo\.io/requires-showback:\s*["']?([^"'\n]+?)["']?\s*$`)
	m := re.FindStringSubmatch(string(b))
	if m == nil {
		t.Fatal("Chart.yaml has no krateo.io/requires-showback annotation")
	}
	if want := ">= " + PieceEpochFloor; m[1] != want {
		t.Fatalf("krateo.io/requires-showback is %q, the startup check's floor is %q", m[1], want)
	}
	// The chart's floor is the highest of the floors its startup checks enforce.
	for name, f := range map[string]string{"SamplesFloor": SamplesFloor} {
		if semverLess(PieceEpochFloor, f) {
			t.Fatalf("PieceEpochFloor %s is below %s %s", PieceEpochFloor, name, f)
		}
	}
	if !regexp.MustCompile(`(?m)^\s+krateo\.io/requires-showback-reason:\s*\S`).Match(b) {
		t.Fatal("the floor has no krateo.io/requires-showback-reason")
	}
}

func semverLess(a, b string) bool {
	pa, pb := strings.Split(a, "."), strings.Split(b, ".")
	for i := 0; i < 3; i++ {
		x, _ := strconv.Atoi(pa[i])
		y, _ := strconv.Atoi(pb[i])
		if x != y {
			return x < y
		}
	}
	return false
}

func TestCheckUsagePieceEpochTellsBelowFloorFromUnknown(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		body   string
		below  bool
		err    bool
	}{
		{"announced", 200, `{"usagePieces":true,"usagePieceEpoch":true}`, false, false},
		{"older showback", 404, `404 page not found`, true, true},
		{"epoch not announced", 200, `{"usagePieces":true,"usageSamples":true}`, true, true},
		{"showback down", 503, `starting`, false, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(c.status)
			_, _ = w.Write([]byte(c.body))
		}))
		err := (&Client{BaseURL: srv.URL, HTTP: srv.Client()}).CheckUsagePieceEpoch(context.Background())
		srv.Close()
		var below *PieceEpochBelowFloorError
		if got := errors.As(err, &below); got != c.below || (err != nil) != c.err {
			t.Errorf("%s: below=%v err=%v, want below=%v err=%v", c.name, got, err, c.below, c.err)
		}
	}
}

// A record without an epoch is byte-identical to what this client always sent; epoch 0 (the first holder of a new Lease) is sent.
func TestPieceEpochOnTheWire(t *testing.T) {
	none, _ := json.Marshal(UsageRecord{})
	if strings.Contains(string(none), "piece_epoch") {
		t.Errorf("an absent epoch is sent: %s", none)
	}
	if strings.Contains(string(none), "piece_lease") {
		t.Errorf("an absent Lease is sent: %s", none)
	}
	zero, at := uint32(0), uint32(1780000000)
	b, _ := json.Marshal(UsageRecord{PieceEpoch: &zero, PieceLease: "ns/n", PieceLeaseAt: &at})
	for _, w := range []string{`"piece_epoch":0`, `"piece_lease":"ns/n"`, `"piece_lease_at":1780000000`} {
		if !strings.Contains(string(b), w) {
			t.Errorf("%s is not sent: %s", w, b)
		}
	}
}

func TestCheckResourceTagsTellsBelowFloorFromUnknown(t *testing.T) {
	for _, tc := range []struct {
		name       string
		code       int
		body       string
		wantBelow  bool
		wantAnyErr bool
	}{
		{"announced", 200, `{"usagePieces":true,"resourceTags":true}`, false, false},
		{"not announced", 200, `{"usagePieces":true}`, true, true},
		{"false", 200, `{"resourceTags":false}`, true, true},
		{"no capabilities endpoint", 404, ``, true, true},
		{"refusal is not a floor", 401, ``, false, true},
		{"server error is not a floor", 500, ``, false, true},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.code)
			_, _ = w.Write([]byte(tc.body))
		}))
		err := (&Client{BaseURL: srv.URL, HTTP: srv.Client()}).CheckResourceTags(context.Background())
		srv.Close()
		var below *ResourceTagsBelowFloorError
		if got := errors.As(err, &below); got != tc.wantBelow || (err != nil) != tc.wantAnyErr {
			t.Errorf("%s: err %v below=%v", tc.name, err, got)
		}
	}
}

func TestResourceRevisionWithoutTagsIsByteIdentical(t *testing.T) {
	b, _ := json.Marshal(ResourceRevision{Tenant: "t", ResourceID: "r", Type: TypeComposition})
	if strings.Contains(string(b), "tags") {
		t.Errorf("an untagged revision serialises tags: %s", b)
	}
	b, _ = json.Marshal(ResourceRevision{Tenant: "t", Tags: map[string]string{"environment": "prod"}})
	if !strings.Contains(string(b), `"tags":{"environment":"prod"}`) {
		t.Errorf("tags not serialised: %s", b)
	}
}
