package showback

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"
)

// This file is the collector's side of the child reader contract: the resource ledger
// (POST /v1/resources, GET /v1/resources?open=true), the observed totals (POST /v1/observed) and
// the feed heartbeat (POST /v1/heartbeat). Field names are the contract's, verbatim.

// Feeds a heartbeat or an observed row belongs to.
const (
	FeedCompute  = "compute"
	FeedExternal = "external"
)

// Heartbeat statuses. Only StatusOK advances the watermark; every other status says why not.
const (
	StatusOK            = "ok"
	StatusUnreachable   = "unreachable"
	StatusUnauthorized  = "unauthorized"
	StatusForbiddenKind = "forbidden_kind"
	StatusMissingAccess = "no_credential"
	StatusNeverObserved = "never_observed"
)

// Resource types of a ledger revision.
const (
	TypeComposition     = "composition"
	TypeManagedResource = "managed-resource"
)

// LedgerSource is the writer source of resources, observed rows and heartbeats.
const LedgerSource = "ledger-reader"

// ResourceRevision is one revision of a resource in the ledger. A change of class, size or
// attributes is a new revision (new RevisionStart); closing a resource re-sends the same key with
// EndedAt set. The key is (ResourceID, Metric).
type ResourceRevision struct {
	Tenant           string            `json:"tenant"`
	Org              string            `json:"org,omitempty"`
	CompositionID    string            `json:"composition_id"`
	ResourceID       string            `json:"resource_id"`
	Type             string            `json:"type"`
	Blueprint        string            `json:"blueprint"`
	BlueprintVersion string            `json:"blueprint_version"`
	Metric           string            `json:"metric"`
	Attributes       map[string]string `json:"attributes"`
	// Tags are the configured labels of the composition the resource belongs to (the composition's own revision: its own labels), only
	// the configured keys, bounded by the collector. Omitted when there are none, so a revision without tags is byte-identical to what
	// this client always sent. A change of a tag is a new revision.
	Tags           map[string]string `json:"tags,omitempty"`
	Quantity       float64           `json:"quantity"`
	Unit           string            `json:"unit"`
	StartedAt      time.Time         `json:"started_at"`
	RevisionStart  time.Time         `json:"revision_start"`
	EndedAt        *time.Time        `json:"ended_at"`
	EndedEstimated bool              `json:"ended_estimated"`
}

// Key identifies the resource a revision belongs to.
func (r ResourceRevision) Key() string { return r.ResourceID + "\x00" + r.Metric }

// Open reports whether the revision has no end.
func (r ResourceRevision) Open() bool { return r.EndedAt == nil }

// Validate applies the checks the collector can make before showback does.
func (r ResourceRevision) Validate() error {
	switch {
	case r.Tenant == "":
		return errors.New("tenant is required")
	case r.ResourceID == "":
		return errors.New("resource_id is required")
	case r.Type != TypeComposition && r.Type != TypeManagedResource:
		return fmt.Errorf("type %q is not composition or managed-resource", r.Type)
	case r.StartedAt.IsZero() || r.RevisionStart.IsZero():
		return errors.New("started_at and revision_start are required")
	case r.EndedAt != nil && r.EndedAt.Before(r.StartedAt):
		return errors.New("ended_at is before started_at")
	}
	return nil
}

// ObservedRow is one observed total of a feed over a window.
type ObservedRow struct {
	Feed        string    `json:"feed"`
	Tenant      string    `json:"tenant"`
	Metric      string    `json:"metric"`
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
	Quantity    float64   `json:"quantity"`
	Unit        string    `json:"unit"`
	// PieceStart is where inside the window the span this row covers starts; absent when the row covers the window from its start.
	// showback sums the pieces of a window and replaces a re-posted piece.
	PieceStart *time.Time `json:"piece_start,omitempty"`
}

// SampleRow is one one-minute utilization sample (POST /v1/samples): a monitoring series, never rated.
type SampleRow struct {
	Feed   string `json:"feed"`
	Tenant string `json:"tenant"`
	// CompositionID is empty for the feed's total for the tenant.
	CompositionID string    `json:"composition_id,omitempty"`
	Metric        string    `json:"metric"`
	Unit          string    `json:"unit"`
	Minute        time.Time `json:"minute"`
	Quantity      float64   `json:"quantity"`
	Source        string    `json:"source"`
}

// Heartbeat reports the outcome of one snapshot of one feed of one tenant.
type Heartbeat struct {
	Feed       string    `json:"feed"`
	Tenant     string    `json:"tenant"`
	ObservedAt time.Time `json:"observed_at"`
	Status     string    `json:"status"`
	Detail     string    `json:"detail,omitempty"`
}

// Roster is the set of tenants found alive in one complete listing of the children. Showback expects only the tenants of the latest
// roster to report: a tenant absent from it is retired from the freshness check (its history is kept). Tenants is never nil: an empty
// roster says that no tenant is alive.
type Roster struct {
	ObservedAt time.Time `json:"observed_at"`
	Tenants    []string  `json:"tenants"`
}

// PostRoster sends the roster (POST /v1/roster). Send it only from a successful, complete listing.
func (c *Client) PostRoster(ctx context.Context, ro Roster) error {
	if ro.Tenants == nil {
		ro.Tenants = []string{}
	}
	return c.do(ctx, http.MethodPost, "/v1/roster", ro, nil)
}

// PostResources sends ledger revisions.
func (c *Client) PostResources(ctx context.Context, revs []ResourceRevision) error {
	if len(revs) == 0 {
		return nil
	}
	for i, r := range revs {
		if err := r.Validate(); err != nil {
			return fmt.Errorf("revision %d (%s): %w", i, r.ResourceID, err)
		}
	}
	return c.do(ctx, http.MethodPost, "/v1/resources", map[string]any{"revisions": revs}, nil)
}

// PostObserved sends observed totals.
func (c *Client) PostObserved(ctx context.Context, rows []ObservedRow) error {
	if len(rows) == 0 {
		return nil
	}
	return c.do(ctx, http.MethodPost, "/v1/observed", map[string]any{"rows": rows}, nil)
}

// PostSamples sends one-minute samples.
func (c *Client) PostSamples(ctx context.Context, rows []SampleRow) error {
	if len(rows) == 0 {
		return nil
	}
	return c.do(ctx, http.MethodPost, "/v1/samples", map[string]any{"rows": rows}, nil)
}

// PostHeartbeat sends one heartbeat.
func (c *Client) PostHeartbeat(ctx context.Context, hb Heartbeat) error {
	return c.do(ctx, http.MethodPost, "/v1/heartbeat", hb, nil)
}

// OpenResources reads the tenant's open ledger rows (GET /v1/resources?tenant=&open=true). The
// answer is read as a bare array of revisions or as an object holding the array under
// "revisions", "resources" or "items" (the contract names the content, not the envelope).
func (c *Client) OpenResources(ctx context.Context, tenant string) ([]ResourceRevision, error) {
	var raw json.RawMessage
	q := url.Values{"tenant": {tenant}, "open": {"true"}}
	if err := c.do(ctx, http.MethodGet, "/v1/resources?"+q.Encode(), nil, &raw); err != nil {
		return nil, err
	}
	return decodeRevisions(raw)
}

func decodeRevisions(raw json.RawMessage) ([]ResourceRevision, error) {
	var arr []ResourceRevision
	if err := json.Unmarshal(raw, &arr); err == nil {
		return arr, nil
	}
	var env map[string]json.RawMessage
	if err := json.Unmarshal(raw, &env); err != nil {
		return nil, fmt.Errorf("showback open resources: unexpected answer: %w", err)
	}
	for _, k := range []string{"revisions", "resources", "items"} {
		if v, ok := env[k]; ok {
			if err := json.Unmarshal(v, &arr); err != nil {
				return nil, fmt.Errorf("showback open resources: %q does not decode: %w", k, err)
			}
			return arr, nil
		}
	}
	return nil, errors.New("showback open resources: the answer holds no revisions")
}
