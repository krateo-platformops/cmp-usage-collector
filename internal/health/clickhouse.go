package health

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
)

// TableDDL is the emitter's ch_bootstrap_health_table statement (database and table substituted),
// with the emitter's `service` column named `blueprint`: it has always held the blueprint name.
func TableDDL(database, table string) string {
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.%s ("+
		" record_id String,"+
		" org LowCardinality(String),"+
		" tenant LowCardinality(String),"+
		" blueprint LowCardinality(String),"+
		" component LowCardinality(String),"+
		" status Enum8('OK' = 1, 'Warning' = 2, 'Critical' = 3, 'Unknown' = 4),"+
		" reason String,"+
		" checked_at DateTime64(3, 'UTC') DEFAULT now64(3)"+
		") ENGINE = ReplacingMergeTree(checked_at)"+
		" PARTITION BY toYYYYMM(checked_at)"+
		" ORDER BY (org, tenant, blueprint, component, record_id)", database, table)
}

// Write failure reasons (metric label values).
const (
	ReasonCHUnreachable = "clickhouse_unreachable" // no HTTP answer at all
	ReasonCHRefused     = "clickhouse_refused"     // an answer, not a success (auth, grants, schema)
	ReasonCHBootstrap   = "clickhouse_bootstrap"   // the table could not be created
)

// WriteError is a failed write, with its reason and ClickHouse's error code when it answered.
type WriteError struct {
	Reason string
	Code   string // X-ClickHouse-Exception-Code, when ClickHouse answered
	Err    error
}

func (e *WriteError) Error() string {
	if e.Code != "" {
		return fmt.Sprintf("%s (ClickHouse code %s): %v", e.Reason, e.Code, e.Err)
	}
	return e.Reason + ": " + e.Err.Error()
}

func (e *WriteError) Unwrap() error { return e.Err }

var ident = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// ValidIdent reports whether a database or table name is a plain identifier (they are
// interpolated into SQL).
func ValidIdent(s string) bool { return ident.MatchString(s) }

// Writer inserts health rows into ClickHouse over its HTTP interface, as the emitter's ch_insert
// does (INSERT ... FORMAT JSONEachRow), with the collector's OWN ClickHouse user.
type Writer struct {
	URL      string // e.g. http://krateo-clickstack-clickhouse-clickhouse-headless.krateo-system.svc:8123
	Username string
	Password string
	Database string // default
	Table    string // health_records
	// Bootstrap creates the table when missing (the emitter's bootstrapHealthTable).
	Bootstrap bool
	HTTP      *http.Client

	mu           sync.Mutex
	bootstrapped bool
}

// Write inserts the rows. Any failure is returned, never swallowed: the caller surfaces it.
func (w *Writer) Write(ctx context.Context, rows []Record) error {
	if len(rows) == 0 {
		return nil
	}
	if err := w.bootstrap(ctx); err != nil {
		return err
	}
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			return &WriteError{Reason: ReasonCHRefused, Err: err}
		}
	}
	err := w.query(ctx, fmt.Sprintf("INSERT INTO %s.%s FORMAT JSONEachRow", w.Database, w.Table), w.Database, body.Bytes())
	var we *WriteError
	if errors.As(err, &we) && we.Code == codeUnknownTable {
		// Dropped behind our back: create it again on the next attempt.
		w.mu.Lock()
		w.bootstrapped = false
		w.mu.Unlock()
	}
	return err
}

// ClickHouse error codes the writer acts on.
const (
	codeUnknownTable    = "60"
	codeUnknownDatabase = "81"
)

// bootstrap is ch_bootstrap_health_table, done once per process (and again after the table is
// found missing). It needs only CREATE TABLE on the one table: the database is created (the
// emitter's unpinned CREATE DATABASE IF NOT EXISTS) only when ClickHouse says it does not
// exist, so the usual case asks for no database-level grant.
func (w *Writer) bootstrap(ctx context.Context) error {
	if !w.Bootstrap {
		return nil
	}
	w.mu.Lock()
	done := w.bootstrapped
	w.mu.Unlock()
	if done {
		return nil
	}
	// An estate that still has the table with its old `service` column is rebuilt first.
	err := w.migrateLegacy(ctx)
	var we *WriteError
	if err != nil {
		if errors.As(err, &we) && we.Reason == ReasonCHRefused {
			we.Reason = ReasonCHBootstrap
		}
		return err
	}
	ddl := TableDDL(w.Database, w.Table)
	err = w.query(ctx, ddl, "", nil)
	if errors.As(err, &we) && we.Code == codeUnknownDatabase {
		if err = w.query(ctx, "CREATE DATABASE IF NOT EXISTS "+w.Database, "", nil); err == nil {
			err = w.query(ctx, ddl, "", nil)
		}
	}
	if err != nil {
		if errors.As(err, &we) && we.Reason == ReasonCHRefused {
			we.Reason = ReasonCHBootstrap
		}
		return err
	}
	w.mu.Lock()
	w.bootstrapped = true
	w.mu.Unlock()
	return nil
}

// stageSuffix names the copy a migration builds next to the table.
const stageSuffix = "__blueprint_mig"

// scalar runs a query that answers one value.
func (w *Writer) scalar(ctx context.Context, sql string) (string, error) {
	var out strings.Builder
	if err := w.do(ctx, sql, "", nil, &out); err != nil {
		return "", err
	}
	return strings.TrimSpace(out.String()), nil
}

// migrateLegacy rebuilds the health table when it still has the emitter's `service` column,
// which is in the sorting key and so cannot be renamed: a copy with `blueprint` is created from
// TableDDL, filled from the old table, the row counts are compared, the two are swapped with
// EXCHANGE TABLES, and the old table is dropped only once the new one holds at least its rows.
// record_id is copied as it is. A table that is already new, absent, or on an estate where the
// database does not exist yet is not touched, so a re-run is a no-op.
//
// It needs more than the INSERT and CREATE TABLE the collector otherwise has (see the chart's
// values): SELECT, DROP TABLE and ALTER on this table and its staging copy. Without them the
// bootstrap fails with clickhouse_bootstrap and says which statement was refused.
func (w *Writer) migrateLegacy(ctx context.Context) error {
	q := func(format string, a ...any) string { return fmt.Sprintf(format, a...) }
	db, tbl, stage := w.Database, w.Table, w.Table+stageSuffix
	hasService := func(table string) (bool, error) {
		n, err := w.scalar(ctx, q("SELECT count() FROM system.columns WHERE database = '%s' AND table = '%s' AND name = 'service'", db, table))
		return n != "" && n != "0", err
	}
	exists := func(table string) (bool, error) {
		n, err := w.scalar(ctx, q("SELECT count() FROM system.tables WHERE database = '%s' AND name = '%s'", db, table))
		return n != "" && n != "0", err
	}
	count := func(table string) (int64, error) {
		n, err := w.scalar(ctx, q("SELECT count() FROM %s.%s FINAL", db, table))
		if err != nil {
			return 0, err
		}
		return strconv.ParseInt(n, 10, 64)
	}
	legacy, err := hasService(tbl)
	if err != nil {
		return err
	}
	if legacy {
		create := strings.Replace(TableDDL(db, tbl), "CREATE TABLE IF NOT EXISTS "+db+"."+tbl+" (", "CREATE TABLE "+db+"."+stage+" (", 1)
		steps := []string{
			q("DROP TABLE IF EXISTS %s.%s", db, stage), // a partial copy of an interrupted run
			create,
			q("INSERT INTO %[1]s.%[2]s (record_id, org, tenant, blueprint, component, status, reason, checked_at) "+
				"SELECT record_id, org, tenant, service, component, status, reason, checked_at FROM %[1]s.%[3]s "+
				"SETTINGS max_partitions_per_insert_block = 0", db, stage, tbl),
		}
		for _, st := range steps {
			if err := w.query(ctx, st, "", nil); err != nil {
				return err
			}
		}
		want, err := count(tbl)
		if err != nil {
			return err
		}
		got, err := count(stage)
		if err != nil {
			return err
		}
		if got != want {
			return &WriteError{Reason: ReasonCHBootstrap, Err: fmt.Errorf("migrating %s.%s: the copy holds %d rows, the original %d: nothing was swapped", db, tbl, got, want)}
		}
		if err := w.query(ctx, q("EXCHANGE TABLES %s.%s AND %s.%s", db, tbl, db, stage), "", nil); err != nil {
			return err
		}
	}
	// The old table sits under the staging name (just swapped, or a previous run stopped before
	// the drop): drop it once the new table holds at least its rows.
	ex, err := exists(stage)
	if err != nil || !ex {
		return err
	}
	if old, err := hasService(stage); err != nil || !old {
		return err
	}
	oldN, err := count(stage)
	if err != nil {
		return err
	}
	newN, err := count(tbl)
	if err != nil {
		return err
	}
	if newN < oldN {
		return &WriteError{Reason: ReasonCHBootstrap, Err: fmt.Errorf("migrating %s.%s: the new table holds %d rows but the old %s holds %d: the old table is kept", db, tbl, newN, stage, oldN)}
	}
	return w.query(ctx, q("DROP TABLE %s.%s", db, stage), "", nil)
}

func (w *Writer) query(ctx context.Context, sql, database string, body []byte) error {
	return w.do(ctx, sql, database, body, nil)
}

func (w *Writer) do(ctx context.Context, sql, database string, body []byte, answer io.Writer) error {
	params := url.Values{"query": {sql}}
	if database != "" {
		params.Set("database", database)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(w.URL, "/")+"/?"+params.Encode(), bytes.NewReader(body))
	if err != nil {
		return &WriteError{Reason: ReasonCHUnreachable, Err: err}
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if w.Username != "" {
		req.Header.Set("X-ClickHouse-User", w.Username)
		req.Header.Set("X-ClickHouse-Key", w.Password)
	}
	cl := w.HTTP
	if cl == nil {
		cl = http.DefaultClient
	}
	resp, err := cl.Do(req)
	if err != nil {
		return &WriteError{Reason: ReasonCHUnreachable, Err: err}
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if answer != nil && resp.StatusCode == http.StatusOK {
		_, _ = answer.Write(msg)
	}
	if resp.StatusCode != http.StatusOK {
		return &WriteError{Reason: ReasonCHRefused, Code: resp.Header.Get("X-ClickHouse-Exception-Code"),
			Err: fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(firstLine(string(msg))))}
	}
	return nil
}

func firstLine(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		return s[:i]
	}
	return s
}
