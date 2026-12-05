package health

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeCH is ClickHouse's HTTP interface for the statements the writer issues, with the
// collector's user and the grants it needs (CREATE TABLE + INSERT on the one table).
type fakeCH struct {
	mu        sync.Mutex
	srv       *httptest.Server
	dbs       map[string]bool
	tables    map[string]bool
	rows      map[string]Record // by record_id (ReplacingMergeTree FINAL)
	queries   []string
	users     []string
	databases []string
	canCreate bool // CREATE DATABASE granted
}

func newFakeCH(t *testing.T) *fakeCH {
	f := &fakeCH{dbs: map[string]bool{"default": true}, tables: map[string]bool{}, rows: map[string]Record{}}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.mu.Lock()
		defer f.mu.Unlock()
		q := r.URL.Query().Get("query")
		if strings.HasPrefix(q, "SELECT count() FROM system.") {
			// The migration's probes (no legacy table here): not part of the statements asserted below.
			_, _ = io.WriteString(w, "0\n")
			return
		}
		f.queries = append(f.queries, q)
		f.users = append(f.users, r.Header.Get("X-ClickHouse-User"))
		f.databases = append(f.databases, r.URL.Query().Get("database"))
		fail := func(code string, msg string) {
			w.Header().Set("X-ClickHouse-Exception-Code", code)
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = io.WriteString(w, "Code: "+code+". DB::Exception: "+msg+"\n")
		}
		if r.Header.Get("X-ClickHouse-User") != "cmp_usage_collector" || r.Header.Get("X-ClickHouse-Key") != "s3cret" {
			fail("516", "Authentication failed")
			return
		}
		switch {
		case strings.HasPrefix(q, "CREATE DATABASE IF NOT EXISTS "):
			if !f.canCreate {
				fail("497", "Not enough privileges")
				return
			}
			f.dbs[strings.TrimPrefix(q, "CREATE DATABASE IF NOT EXISTS ")] = true
		case strings.HasPrefix(q, "CREATE TABLE IF NOT EXISTS "):
			name := strings.Fields(strings.TrimPrefix(q, "CREATE TABLE IF NOT EXISTS "))[0]
			if !f.dbs[strings.Split(name, ".")[0]] {
				fail("81", "Database does not exist")
				return
			}
			f.tables[name] = true
		case strings.HasPrefix(q, "INSERT INTO "):
			name := strings.Fields(strings.TrimPrefix(q, "INSERT INTO "))[0]
			if !f.tables[name] {
				fail("60", "Unknown table expression identifier")
				return
			}
			dec := json.NewDecoder(r.Body)
			for dec.More() {
				var rec Record
				if err := dec.Decode(&rec); err != nil {
					fail("27", err.Error())
					return
				}
				f.rows[rec.RecordID] = rec
			}
		default:
			fail("62", "Syntax error")
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func testRows() []Record {
	ws := time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC)
	return Rows("default", "alice", "openstack", ws, ws.Add(25*time.Second),
		[]Component{{"identity", OK, "http 200"}, {"image", OK, "http 300"}, {ServiceComponent, OK, WorstReason}})
}

func TestWriterBootstrapsOnceThenInserts(t *testing.T) {
	f := newFakeCH(t)
	w := &Writer{URL: f.srv.URL, Username: "cmp_usage_collector", Password: "s3cret", Database: "default", Table: "health_records", Bootstrap: true}
	for i := 0; i < 2; i++ {
		if err := w.Write(context.Background(), testRows()); err != nil {
			t.Fatal(err)
		}
	}
	if len(f.rows) != 3 {
		t.Fatalf("rows: %d (re-writing a window must replace, not add)", len(f.rows))
	}
	if f.queries[0] != TableDDL("default", "health_records") || len(f.queries) != 3 {
		t.Fatalf("queries: %q", f.queries)
	}
	if !strings.Contains(f.queries[0], "ENGINE = ReplacingMergeTree(checked_at)") ||
		!strings.Contains(f.queries[0], "status Enum8('OK' = 1, 'Warning' = 2, 'Critical' = 3, 'Unknown' = 4)") {
		t.Fatalf("DDL: %s", f.queries[0])
	}
	if f.queries[1] != "INSERT INTO default.health_records FORMAT JSONEachRow" || f.databases[1] != "default" {
		t.Fatalf("insert: %q db=%q", f.queries[1], f.databases[1])
	}
	for _, u := range f.users {
		if u != "cmp_usage_collector" {
			t.Fatalf("a statement ran as %q", u)
		}
	}
	r := f.rows[RecordID("default", "alice", "openstack", "image", time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC))]
	if r.Status != OK || r.Reason != "http 300" || r.CheckedAt != "2026-11-01 11:05:25" || r.Tenant != "alice" {
		t.Fatalf("row: %+v", r)
	}
}

func TestWriterCreatesTheDatabaseOnlyWhenMissing(t *testing.T) {
	f := newFakeCH(t)
	f.canCreate = true
	w := &Writer{URL: f.srv.URL, Username: "cmp_usage_collector", Password: "s3cret", Database: "health", Table: "health_records", Bootstrap: true}
	if err := w.Write(context.Background(), testRows()); err != nil {
		t.Fatal(err)
	}
	if strings.Join(f.queries[:3], "|") != TableDDL("health", "health_records")+"|CREATE DATABASE IF NOT EXISTS health|"+TableDDL("health", "health_records") {
		t.Fatalf("queries: %q", f.queries)
	}
	if f.databases[1] != "" {
		t.Fatalf("CREATE DATABASE pinned to %q", f.databases[1])
	}
}

func TestWriterFailuresAreReturnedWithReasons(t *testing.T) {
	f := newFakeCH(t)
	var we *WriteError

	// Wrong credential: refused at bootstrap.
	w := &Writer{URL: f.srv.URL, Username: "cmp_usage_collector", Password: "wrong", Database: "default", Table: "health_records", Bootstrap: true}
	err := w.Write(context.Background(), testRows())
	if !errors.As(err, &we) || we.Reason != ReasonCHBootstrap || we.Code != "516" {
		t.Fatalf("auth: %v", err)
	}
	if strings.Contains(err.Error(), "wrong") {
		t.Fatal("the password is in the error")
	}

	// No bootstrap and no table: refused at insert.
	w = &Writer{URL: f.srv.URL, Username: "cmp_usage_collector", Password: "s3cret", Database: "default", Table: "health_records"}
	if err := w.Write(context.Background(), testRows()); !errors.As(err, &we) || we.Reason != ReasonCHRefused || we.Code != "60" {
		t.Fatalf("no table: %v", err)
	}

	// The table dropped behind the writer's back: the next write creates it again.
	w.Bootstrap = true
	if err := w.Write(context.Background(), testRows()); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.tables = map[string]bool{}
	f.mu.Unlock()
	if err := w.Write(context.Background(), testRows()); !errors.As(err, &we) || we.Code != "60" {
		t.Fatalf("dropped table: %v", err)
	}
	if err := w.Write(context.Background(), testRows()); err != nil {
		t.Fatalf("re-bootstrap: %v", err)
	}

	// ClickHouse absent: unreachable.
	f.srv.Close()
	if err := w.Write(context.Background(), testRows()); !errors.As(err, &we) || we.Reason != ReasonCHUnreachable {
		t.Fatalf("absent: %v", err)
	}
	// Nothing to write is not a write.
	if err := w.Write(context.Background(), nil); err != nil {
		t.Fatal(err)
	}
}

func TestValidIdent(t *testing.T) {
	for s, ok := range map[string]bool{"default": true, "health_records": true, "a1": true, "": false, "1a": false, "a.b": false, "a;DROP": false, "a b": false} {
		if ValidIdent(s) != ok {
			t.Errorf("%q", s)
		}
	}
}
