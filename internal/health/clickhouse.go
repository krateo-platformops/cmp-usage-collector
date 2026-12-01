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
	"strings"
	"sync"
)

// TableDDL is the emitter's ch_bootstrap_health_table statement, verbatim (database and table
// substituted).
func TableDDL(database, table string) string {
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s.%s ("+
		" record_id String,"+
		" org LowCardinality(String),"+
		" tenant LowCardinality(String),"+
		" service LowCardinality(String),"+
		" component LowCardinality(String),"+
		" status Enum8('OK' = 1, 'Warning' = 2, 'Critical' = 3, 'Unknown' = 4),"+
		" reason String,"+
		" checked_at DateTime64(3, 'UTC') DEFAULT now64(3)"+
		") ENGINE = ReplacingMergeTree(checked_at)"+
		" PARTITION BY toYYYYMM(checked_at)"+
		" ORDER BY (org, tenant, service, component, record_id)", database, table)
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
	ddl := TableDDL(w.Database, w.Table)
	err := w.query(ctx, ddl, "", nil)
	var we *WriteError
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

func (w *Writer) query(ctx context.Context, sql, database string, body []byte) error {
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
