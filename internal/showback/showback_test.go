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
	"strings"
	"testing"
	"time"
)

// The vectors were computed with the OpenStack blueprint's contract emitter algorithm
// (files/contract-emitter.py deterministic_id, which states it reproduces showback's
// deterministicID byte for byte), so the three implementations agree.
func TestRecordIDMatchesShowbackAndEmitter(t *testing.T) {
	cases := []struct {
		org, tenant, blueprint, resource, metric, window, want string
	}{
		{"org-a", "tenant-1", "compute", "vm-42", "cpu_core_hours", "2026-01-10T10:00:00Z", "a77e129f9ba0865595cf2191ad449fe0"},
		{"default", "alice", "openstack", "p-1", "vcpu.used", "2026-11-01T10:05:00Z", "8a16f70d1a594a062f8b06c22ebe99e4"},
	}
	for _, c := range cases {
		ws, err := time.Parse(time.RFC3339, c.window)
		if err != nil {
			t.Fatal(err)
		}
		if got := RecordID(c.org, c.tenant, c.blueprint, c.resource, c.metric, ws); got != c.want {
			t.Errorf("RecordID(%s,%s,...) = %s, want %s", c.org, c.tenant, got, c.want)
		}
		// Same instant in another zone: showback renders the window in UTC before hashing.
		if got := RecordID(c.org, c.tenant, c.blueprint, c.resource, c.metric, ws.In(time.FixedZone("x", 3600))); got != c.want {
			t.Errorf("RecordID not zone independent: %s", got)
		}
	}
}

func TestRecordIDSeparatesTenants(t *testing.T) {
	ws := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	if RecordID("o", "alice", "s", "r", "m", ws) == RecordID("o", "bob", "s", "r", "m", ws) {
		t.Fatal("two tenants share a record id")
	}
	// NUL separation: "ab"+"c" must differ from "a"+"bc".
	if RecordID("o", "ab", "c", "r", "m", ws) == RecordID("o", "a", "bc", "r", "m", ws) {
		t.Fatal("part boundaries are not separated")
	}
}

func record() UsageRecord {
	ws := time.Date(2026, 11, 1, 10, 0, 0, 0, time.UTC)
	return UsageRecord{
		RecordID: RecordID("default", "alice", "openstack", "p", "vcpu.used", ws),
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
