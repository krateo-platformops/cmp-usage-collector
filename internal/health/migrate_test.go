package health

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

// Real-ClickHouse tests of the service -> blueprint migration of the health table. They run
// when HEALTH_TEST_CLICKHOUSE_HTTP is set to ClickHouse's HTTP address (http://host:8123) and
// are skipped otherwise; CI sets it.
func chURL(t *testing.T) string {
	u := os.Getenv("HEALTH_TEST_CLICKHOUSE_HTTP")
	if u == "" {
		t.Skip("HEALTH_TEST_CLICKHOUSE_HTTP not set")
	}
	return u
}

func chQuery(t *testing.T, base, sql string) string {
	t.Helper()
	resp, err := http.Post(base+"/?query="+url.QueryEscape(sql), "text/plain", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 {
		t.Fatalf("%s: %s", sql, b)
	}
	return strings.TrimSpace(string(b))
}

// legacyDDL is the table as the emitter (and this collector, before the rename) created it.
func legacyDDL(db, table string) string {
	return strings.NewReplacer("blueprint", "service").Replace(TableDDL(db, table))
}

func newDB(t *testing.T, base string) string {
	db := fmt.Sprintf("hm_%d", time.Now().UnixNano())
	chQuery(t, base, "CREATE DATABASE "+db)
	t.Cleanup(func() { chQuery(t, base, "DROP DATABASE IF EXISTS "+db+" SYNC") })
	return db
}

func tableUUID(t *testing.T, base, db string) string {
	return chQuery(t, base, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupArray(concat(name, ':', toString(uuid)))), ',') FROM system.tables WHERE database='%s'", db))
}

func hasCol(t *testing.T, base, db, table, col string) bool {
	return chQuery(t, base, fmt.Sprintf("SELECT count() FROM system.columns WHERE database='%s' AND table='%s' AND name='%s'", db, table, col)) == "1"
}

func writer(base, db string) *Writer {
	return &Writer{URL: base, Database: db, Table: "health_records", Bootstrap: true}
}

func seedLegacy(t *testing.T, base, db string, n int) (ids string, ws time.Time) {
	t.Helper()
	chQuery(t, base, legacyDDL(db, "health_records"))
	ws = time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC)
	var vals []string
	for i := 0; i < n; i++ {
		id := RecordID("default", fmt.Sprintf("t%d", i%3), "openstack", fmt.Sprintf("c%d", i), ws)
		vals = append(vals, fmt.Sprintf("('%s','default','t%d','openstack','c%d','OK','http 200','2026-11-01 11:05:2%d')", id, i%3, i, i%10))
	}
	if n > 0 {
		chQuery(t, base, fmt.Sprintf("INSERT INTO %s.health_records (record_id, org, tenant, service, component, status, reason, checked_at) VALUES %s", db, strings.Join(vals, ",")))
	}
	return chQuery(t, base, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupArray(record_id)), ',') FROM %s.health_records", db)), ws
}

func oneRow(ws time.Time) []Record {
	return Rows("default", "t0", "openstack", ws, ws, []Component{{"identity", OK, "x"}})
}

// A table with the old column is refused, loudly, and left exactly as it was: the collector's
// user may not rebuild it (INSERT and CREATE TABLE only), and writing into it would fail row by row.
func TestLegacyHealthTableIsRefusedUntouched(t *testing.T) {
	base := chURL(t)
	for _, rows := range []int{30, 0} {
		t.Run(fmt.Sprintf("%d-rows", rows), func(t *testing.T) {
			db := newDB(t, base)
			before, ws := seedLegacy(t, base, db, rows)
			u1 := tableUUID(t, base, db)
			for i := 0; i < 2; i++ { // and again: still refused, still untouched
				err := writer(base, db).Write(context.Background(), oneRow(ws))
				var we *WriteError
				if !errors.As(err, &we) || we.Reason != ReasonCHBootstrap {
					t.Fatalf("want a clickhouse_bootstrap failure, got %v", err)
				}
				if !strings.Contains(err.Error(), db+".health_records") || !strings.Contains(err.Error(), "docs/usage.md") {
					t.Errorf("the message must name the table and the procedure: %v", err)
				}
			}
			if !hasCol(t, base, db, "health_records", "service") || hasCol(t, base, db, "health_records", "blueprint") {
				t.Error("the table was changed")
			}
			if tableUUID(t, base, db) != u1 {
				t.Error("the table was rebuilt")
			}
			if got := chQuery(t, base, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupArray(record_id)), ',') FROM %s.health_records", db)); got != before {
				t.Error("rows changed")
			}
		})
	}
}

// The documented procedure (MigrationSQL, docs/usage.md) run by an administrator against a
// legacy table: rows and record_ids preserved, the count check shows equal numbers, the new
// table has blueprint and the new sorting key, and the collector then writes into it and a
// second bootstrap changes nothing.
func TestDocumentedMigrationProcedure(t *testing.T) {
	base := chURL(t)
	db := newDB(t, base)
	before, ws := seedLegacy(t, base, db, 30)
	engBefore := chQuery(t, base, fmt.Sprintf("SELECT concat(engine, '|', partition_key) FROM system.tables WHERE database='%s' AND name='health_records'", db))

	stmts := MigrationSQL(db, "health_records")
	if len(stmts) != 5 {
		t.Fatalf("%d statements", len(stmts))
	}
	for i, s := range stmts {
		out := chQuery(t, base, s)
		if i == 2 && out != "30\t30" {
			t.Fatalf("count check: %q", out)
		}
	}
	if hasCol(t, base, db, "health_records", "service") || !hasCol(t, base, db, "health_records", "blueprint") {
		t.Fatal("columns not renamed")
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupArray(record_id)), ',') FROM %s.health_records", db)); got != before {
		t.Error("record_ids changed")
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT sorting_key FROM system.tables WHERE database='%s' AND name='health_records'", db)); got != "org, tenant, blueprint, component, record_id" {
		t.Errorf("sorting key %q", got)
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT concat(engine, '|', partition_key) FROM system.tables WHERE database='%s' AND name='health_records'", db)); got != engBefore {
		t.Errorf("engine/partition %q -> %q", engBefore, got)
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT count() FROM system.tables WHERE database='%s' AND name LIKE '%%%s'", db, StageSuffix)); got != "0" {
		t.Errorf("staging table left: %s", got)
	}
	if err := writer(base, db).Write(context.Background(), oneRow(ws.Add(time.Hour))); err != nil {
		t.Fatal(err)
	}
	u1 := tableUUID(t, base, db)
	if err := writer(base, db).Write(context.Background(), oneRow(ws)); err != nil {
		t.Fatal(err)
	}
	if tableUUID(t, base, db) != u1 {
		t.Error("a second bootstrap rebuilt the table")
	}
}

// The statements in the docs are the ones MigrationSQL returns (for database cmp), so what is
// documented is what is tested.
func TestDocsCarryTheMigrationSQL(t *testing.T) {
	raw, err := os.ReadFile("../../docs/usage.md")
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range MigrationSQL("cmp", "health_records") {
		if !strings.Contains(string(raw), s) {
			t.Errorf("docs/usage.md lacks the statement:\n%s", s)
		}
	}
}

func TestNewHealthTableIsCreatedAndASecondRunIsANoOp(t *testing.T) {
	base := chURL(t)
	db := newDB(t, base)
	ws := time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC)
	if err := writer(base, db).Write(context.Background(), oneRow(ws)); err != nil {
		t.Fatal(err)
	}
	if !hasCol(t, base, db, "health_records", "blueprint") || hasCol(t, base, db, "health_records", "service") {
		t.Fatal("new table has the wrong columns")
	}
	u1 := tableUUID(t, base, db)
	if err := writer(base, db).Write(context.Background(), oneRow(ws)); err != nil {
		t.Fatal(err)
	}
	if tableUUID(t, base, db) != u1 {
		t.Error("second run changed the table")
	}
}

// The record_id of a health row is a sha256 over the NUL-terminated (org, tenant, blueprint,
// component, window start); the value was produced before the rename and must not change.
func TestHealthRecordIDIsStable(t *testing.T) {
	got := RecordID("default", "alice", "openstack", "compute", time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC))
	if got != "cebd5ea224640c69d1e86c13084de9e2" {
		t.Fatalf("record_id changed: %s", got)
	}
}
