package health

import (
	"context"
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

func TestMigrateHealthTable_WithRows(t *testing.T) {
	base := chURL(t)
	db := newDB(t, base)
	chQuery(t, base, legacyDDL(db, "health_records"))
	ws := time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC)
	var vals []string
	for i := 0; i < 30; i++ {
		id := RecordID("default", fmt.Sprintf("t%d", i%3), "openstack", fmt.Sprintf("c%d", i), ws)
		vals = append(vals, fmt.Sprintf("('%s','default','t%d','openstack','c%d','OK','http 200','2026-11-01 11:05:2%d')", id, i%3, i, i%10))
	}
	chQuery(t, base, fmt.Sprintf("INSERT INTO %s.health_records (record_id, org, tenant, service, component, status, reason, checked_at) VALUES %s", db, strings.Join(vals, ",")))
	idsOf := func() string {
		return chQuery(t, base, fmt.Sprintf("SELECT arrayStringConcat(arraySort(groupArray(record_id)), ',') FROM %s.health_records", db))
	}
	before := idsOf()
	engBefore := chQuery(t, base, fmt.Sprintf("SELECT concat(engine, '|', partition_key) FROM system.tables WHERE database='%s' AND name='health_records'", db))

	if err := writer(base, db).Write(context.Background(), Rows("default", "t0", "openstack", ws.Add(time.Hour), ws.Add(time.Hour), []Component{{"identity", OK, "x"}})); err != nil {
		t.Fatal(err)
	}
	if hasCol(t, base, db, "health_records", "service") || !hasCol(t, base, db, "health_records", "blueprint") {
		t.Fatal("columns not renamed")
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT sorting_key FROM system.tables WHERE database='%s' AND name='health_records'", db)); got != "org, tenant, blueprint, component, record_id" {
		t.Errorf("sorting key %q", got)
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT concat(engine, '|', partition_key) FROM system.tables WHERE database='%s' AND name='health_records'", db)); got != engBefore {
		t.Errorf("engine/partition %q -> %q", engBefore, got)
	}
	// The 30 old rows are there with their ids, plus the one new row.
	if got := chQuery(t, base, fmt.Sprintf("SELECT count() FROM %s.health_records WHERE record_id IN ('%s')", db, strings.ReplaceAll(before, ",", "','"))); got != "30" {
		t.Errorf("old rows kept: %s", got)
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT count() FROM %s.health_records", db)); got != "31" {
		t.Errorf("rows: %s", got)
	}
	if got := chQuery(t, base, fmt.Sprintf("SELECT count() FROM system.tables WHERE database='%s' AND name LIKE '%%%s'", db, stageSuffix)); got != "0" {
		t.Errorf("staging table left: %s", got)
	}

	// Second run (a new process: a new Writer): a no-op.
	u1 := tableUUID(t, base, db)
	if err := writer(base, db).Write(context.Background(), Rows("default", "t0", "openstack", ws, ws, []Component{{"identity", OK, "x"}})); err != nil {
		t.Fatal(err)
	}
	if u2 := tableUUID(t, base, db); u2 != u1 {
		t.Errorf("second run rebuilt the table:\n%s\n%s", u1, u2)
	}
}

func TestMigrateHealthTable_EmptyEstates(t *testing.T) {
	base := chURL(t)
	ws := time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC)
	row := Rows("default", "t0", "openstack", ws, ws, []Component{{"identity", OK, "x"}})

	t.Run("new", func(t *testing.T) {
		db := newDB(t, base)
		for i := 0; i < 2; i++ {
			if err := writer(base, db).Write(context.Background(), row); err != nil {
				t.Fatal(err)
			}
		}
		if !hasCol(t, base, db, "health_records", "blueprint") || hasCol(t, base, db, "health_records", "service") {
			t.Fatal("new table has the wrong columns")
		}
	})
	t.Run("legacy-empty", func(t *testing.T) {
		db := newDB(t, base)
		chQuery(t, base, legacyDDL(db, "health_records"))
		if err := writer(base, db).Write(context.Background(), row); err != nil {
			t.Fatal(err)
		}
		if !hasCol(t, base, db, "health_records", "blueprint") || hasCol(t, base, db, "health_records", "service") {
			t.Fatal("not migrated")
		}
	})
}

// The record_id of a health row is a sha256 over the NUL-terminated (org, tenant, blueprint,
// component, window start); the value was produced before the rename and must not change.
func TestHealthRecordIDIsStable(t *testing.T) {
	got := RecordID("default", "alice", "openstack", "compute", time.Date(2026, 11, 1, 11, 5, 0, 0, time.UTC))
	if got != "cebd5ea224640c69d1e86c13084de9e2" {
		t.Fatalf("record_id changed: %s", got)
	}
}
