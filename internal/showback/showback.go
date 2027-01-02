// Package showback is the collector's side of the showback engine's ingest contract
// (krateo-platformops/showback, POST /v1/usage).
//
// The record shape and the recordId rule are showback's, reproduced here byte for byte
// (showback internal/store/types.go UsageRecord, deterministicID, showback >= 0.4.0). The collector always sends
// the recordId itself, so the id of a record does not depend on which showback version
// computes the default, and a record re-collected for the same window replaces the first one
// instead of adding to it.
package showback

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

// UsageRecord is showback's UsageRecord. The JSON field names are the API contract: showback
// rejects unknown fields (400), so a typo here fails loudly instead of zeroing a value.
type UsageRecord struct {
	RecordID    string            `json:"recordId"`
	Org         string            `json:"org"`
	Tenant      string            `json:"tenant"`
	Blueprint   string            `json:"blueprint"`
	ResourceID  string            `json:"resourceId"`
	Metric      string            `json:"metric"`
	Quantity    float64           `json:"quantity"`
	Unit        string            `json:"unit"`
	WindowStart time.Time         `json:"windowStart"`
	WindowEnd   time.Time         `json:"windowEnd"`
	Tags        map[string]string `json:"tags,omitempty"`
	Source      string            `json:"source,omitempty"`
	// CompositionID, BlueprintVersion and Class are the optional fields of the composition-level
	// contract; each is omitted when empty, so a record that carries none is byte-identical to
	// what this client always sent.
	CompositionID    string `json:"composition_id,omitempty"`
	BlueprintVersion string `json:"blueprint_version,omitempty"`
	Class            string `json:"class,omitempty"`
	// PieceStart and PieceEnd are the span of the window this record covers when one process sampled only part of it (a rollout hands
	// the sampling over): the quantity is the integral over the span divided by the whole window, and showback sums the pieces of a
	// window. Each is omitted when the piece starts with its window (PieceStart) or ends with it (PieceEnd), so a record of a window
	// one process covered end to end is byte-identical to what this client always sent.
	PieceStart *time.Time `json:"piece_start,omitempty"`
	PieceEnd   *time.Time `json:"piece_end,omitempty"`
	// PieceEpoch is the lease epoch of the process that sampled the record: the Lease's leaseTransitions when it acquired the Lease. Where
	// two pieces of one window overlap (a frozen holder's late piece), showback rates the lower epoch only for what no higher epoch
	// covers. Omitted when there is no Lease (a record is then byte-identical to what this client always sent). It is not part of the id.
	PieceEpoch *uint32 `json:"piece_epoch,omitempty"`
	// PieceLease and PieceLeaseAt name the Lease the epoch belongs to ("<namespace>/<name>") and the Lease's creation time (Unix seconds).
	// An epoch is comparable only within one Lease (the child reader and the sandbox meter hold different ones), and a Lease deleted and
	// recreated restarts at 0, so showback orders pieces by (creation, epoch) and only within one Lease. They are sent with the epoch or not at all.
	PieceLease   string  `json:"piece_lease,omitempty"`
	PieceLeaseAt *uint32 `json:"piece_lease_at,omitempty"`
}

// Tenure is one holder's tenure of a Lease, as it is stamped on every usage record the holder posts.
type Tenure struct {
	Lease   string // "<namespace>/<name>"
	LeaseAt uint32 // the Lease's creationTimestamp, Unix seconds
	Epoch   uint32 // the Lease's leaseTransitions when this holder acquired it
}

// DefaultSource is the source showback stores a record with when it names none; the id is
// derived from that effective source.
const DefaultSource = "adapter"

// RecordID is showback's deterministicID(source, org, tenant, blueprint, resourceId, metric,
// windowStart) (showback >= 0.4.0): sha256 over the NUL-terminated parts, first 32 hex
// characters, with the window start rendered as UTC RFC3339Nano (whole seconds render without a
// fraction). An empty source is replaced by DefaultSource, as showback does before hashing. The
// source must be the one the record is posted with.
func RecordID(source, org, tenant, blueprint, resourceID, metric string, windowStart time.Time) string {
	return RecordIDFor(source, org, tenant, blueprint, resourceID, metric, windowStart, "", "")
}

// RecordIDFor is RecordID for a record that may carry a composition id and a class: the two are
// appended to the hashed parts only when either is non-empty, so every id computed without them
// is unchanged.
func RecordIDFor(source, org, tenant, blueprint, resourceID, metric string, windowStart time.Time, compositionID, class string) string {
	return RecordIDForPiece(source, org, tenant, blueprint, resourceID, metric, windowStart, windowStart, compositionID, class)
}

// RecordIDForPiece is RecordIDFor for the piece of a window that starts at pieceStart. A piece that starts with its window (the
// whole window, or its first piece) has exactly the id RecordIDFor gives, so data a single process wrote is unchanged. Any other
// piece appends its start (UTC RFC3339Nano) after composition id and class (both always, in that order), so two processes' pieces
// of one window never collide and re-posting a piece is idempotent.
func RecordIDForPiece(source, org, tenant, blueprint, resourceID, metric string, windowStart, pieceStart time.Time, compositionID, class string) string {
	if source == "" {
		source = DefaultSource
	}
	parts := []string{source, org, tenant, blueprint, resourceID, metric, windowStart.UTC().Format(time.RFC3339Nano)}
	later := pieceStart.After(windowStart)
	if compositionID != "" || class != "" || later {
		parts = append(parts, compositionID, class)
	}
	if later {
		parts = append(parts, "piece", pieceStart.UTC().Format(time.RFC3339Nano))
	}
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// Validate applies the checks showback applies on ingest, so a record showback would refuse is
// refused here first, with the reason, before anything is sent.
func (u UsageRecord) Validate() error {
	switch {
	case u.RecordID == "":
		return errors.New("recordId is required")
	case u.Org == "":
		return errors.New("org is required")
	case u.Tenant == "":
		return errors.New("tenant is required")
	case u.Blueprint == "":
		return errors.New("blueprint is required")
	case u.Metric == "":
		return errors.New("metric is required")
	case u.WindowStart.IsZero() || u.WindowEnd.IsZero():
		return errors.New("windowStart and windowEnd are required")
	case !u.WindowEnd.After(u.WindowStart):
		return errors.New("windowEnd must be after windowStart")
	case u.Quantity < 0:
		return errors.New("quantity must be >= 0")
	}
	return nil
}

// PermanentError is a refusal that retrying the same records cannot fix (showback answered
// 4xx). It is counted and reported, never retried in a loop.
type PermanentError struct {
	Status int
	Body   string
}

func (e *PermanentError) Error() string {
	return fmt.Sprintf("showback refused the records: HTTP %d: %s", e.Status, e.Body)
}

// Client posts usage records to showback.
type Client struct {
	BaseURL string
	HTTP    *http.Client
	// TokenFile is the projected ServiceAccount token (audience showback) sent as a Bearer
	// token. It is re-read on EVERY request, because the kubelet rotates the file in place well
	// before the token expires. Empty: no Authorization header (a showback with auth.mode=off).
	TokenFile string
}

// bearer reads the current token. The token is never logged, and never part of an error.
func (c *Client) bearer() (string, error) {
	if c.TokenFile == "" {
		return "", nil
	}
	b, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return "", fmt.Errorf("reading the showback token (is the projected ServiceAccount token mounted?): %w", err)
	}
	t := strings.TrimSpace(string(b))
	if t == "" {
		return "", fmt.Errorf("the showback token file %s is empty", c.TokenFile)
	}
	return t, nil
}

// Post sends the records as one JSON array. showback answers 202 for an accepted batch; the
// batch is all or nothing on its side (it validates every record before inserting any).
func (c *Client) Post(ctx context.Context, records []UsageRecord) error {
	if len(records) == 0 {
		return nil
	}
	for i, r := range records {
		if err := r.Validate(); err != nil {
			return fmt.Errorf("record %d (%s/%s): %w", i, r.ResourceID, r.Metric, err)
		}
	}
	return c.do(ctx, http.MethodPost, "/v1/usage", records, nil)
}

// do sends one request. A non-nil out receives the JSON answer. A 4xx is a PermanentError, any
// other failure is transient.
func (c *Client) do(ctx context.Context, method, path string, in, out any) error {
	var rd io.Reader
	if in != nil {
		body, err := json.Marshal(in)
		if err != nil {
			return err
		}
		rd = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(c.BaseURL, "/")+path, rd)
	if err != nil {
		return err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	token, err := c.bearer()
	if err != nil {
		return err // not a PermanentError: the file may appear (or be rotated in) on the next try
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	hc := c.HTTP
	if hc == nil {
		hc = http.DefaultClient
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("showback unreachable: %w", err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusCreated || resp.StatusCode == http.StatusNoContent:
		if out != nil && resp.StatusCode != http.StatusNoContent {
			if err := json.NewDecoder(io.LimitReader(resp.Body, 64<<20)).Decode(out); err != nil {
				return fmt.Errorf("showback answer does not decode: %w", err)
			}
		}
		return nil
	}
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode >= 400 && resp.StatusCode < 500 {
		return &PermanentError{Status: resp.StatusCode, Body: strings.TrimSpace(string(msg))}
	}
	return fmt.Errorf("showback answered HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
}

// BelowFloorError says showback is older than this collector needs: it does not take the piece fields of a usage record (or the
// piece_start of an observed row) that a rollout makes the collector send, and would refuse the batch.
type BelowFloorError struct{ Detail string }

func (e *BelowFloorError) Error() string {
	return "showback is below the version this collector needs (it does not announce usagePieces, GET /v1/capabilities): " + e.Detail + "; upgrade showback first"
}

// CheckUsagePieces asks showback (GET /v1/capabilities) whether it takes the piece fields. nil: it does. *BelowFloorError: it
// definitely does not (404, or an answer without usagePieces). Any other error: showback could not be asked, which proves nothing.
func (c *Client) CheckUsagePieces(ctx context.Context) error {
	var caps struct {
		UsagePieces bool `json:"usagePieces"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/capabilities", nil, &caps)
	var perm *PermanentError
	switch {
	case err == nil && caps.UsagePieces:
		return nil
	case err == nil:
		return &BelowFloorError{Detail: "usagePieces is not announced"}
	case errors.As(err, &perm) && perm.Status == http.StatusNotFound:
		return &BelowFloorError{Detail: "HTTP 404"}
	}
	return err
}

// PieceEpochFloor is the first showback release that fences billing by lease epoch and announces usagePieceEpoch in GET /v1/capabilities.
// A sampler that holds a Lease sends the epoch, so it refuses to start against an older showback (which would refuse the field), and
// the chart's `krateo.io/requires-showback` is this number (a test keeps them equal), the highest floor any feature of the chart needs.
const PieceEpochFloor = "0.13.3"

// PieceEpochBelowFloorError says showback does not take the lease epoch of a piece.
type PieceEpochBelowFloorError struct{ Detail string }

func (e *PieceEpochBelowFloorError) Error() string {
	return "showback does not accept the lease epoch of a piece (GET /v1/capabilities does not announce usagePieceEpoch): " + e.Detail + "; upgrade showback to " + PieceEpochFloor + " or later first"
}

// CheckUsagePieceEpoch asks showback whether it takes piece_epoch. nil: it does. *PieceEpochBelowFloorError: it definitely does not
// (404, or no usagePieceEpoch). Any other error: showback could not be asked, which proves nothing.
func (c *Client) CheckUsagePieceEpoch(ctx context.Context) error {
	var caps struct {
		UsagePieceEpoch bool `json:"usagePieceEpoch"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/capabilities", nil, &caps)
	var perm *PermanentError
	switch {
	case err == nil && caps.UsagePieceEpoch:
		return nil
	case err == nil:
		return &PieceEpochBelowFloorError{Detail: "usagePieceEpoch is not announced"}
	case errors.As(err, &perm) && perm.Status == http.StatusNotFound:
		return &PieceEpochBelowFloorError{Detail: "HTTP 404"}
	}
	return err
}

// SamplesFloor is the first showback release that announces usageSamples in GET /v1/capabilities. It is the floor CheckUsageSamples
// enforces at start, and the chart declares the same one as `krateo.io/requires-showback` so the installer can refuse a pin below it
// (a test keeps the two equal).
const SamplesFloor = "0.13.2"

// SamplesBelowFloorError says showback does not take one-minute samples (older, or samples are off there).
type SamplesBelowFloorError struct{ Detail string }

func (e *SamplesBelowFloorError) Error() string {
	return "showback does not accept one-minute samples (GET /v1/capabilities does not announce usageSamples): " + e.Detail + "; upgrade showback to " + SamplesFloor + " or later and turn its samples on first"
}

// CheckUsageSamples asks showback (GET /v1/capabilities) whether it takes one-minute samples. nil: it does.
// *SamplesBelowFloorError: it definitely does not (404, or no usageSamples). Any other error: showback could not be asked.
func (c *Client) CheckUsageSamples(ctx context.Context) error {
	var caps struct {
		UsageSamples bool `json:"usageSamples"`
	}
	err := c.do(ctx, http.MethodGet, "/v1/capabilities", nil, &caps)
	var perm *PermanentError
	switch {
	case err == nil && caps.UsageSamples:
		return nil
	case err == nil:
		return &SamplesBelowFloorError{Detail: "usageSamples is not announced"}
	case errors.As(err, &perm) && perm.Status == http.StatusNotFound:
		return &SamplesBelowFloorError{Detail: "HTTP 404"}
	}
	return err
}

// ResourceTagsFloor is the first showback release that announces resourceTags in GET /v1/capabilities. It is no requirement of the chart:
// against an older one the collector sends ledger entries without tags.
const ResourceTagsFloor = "0.17.0"

// ResourceTagsBelowFloorError says showback does not take tags on a ledger entry.
type ResourceTagsBelowFloorError struct{ Detail string }

func (e *ResourceTagsBelowFloorError) Error() string {
	return "showback does not take tags on ledger entries (GET /v1/capabilities does not announce resourceTags): " + e.Detail + "; that needs showback " + ResourceTagsFloor + " or later"
}

// CheckResourceTags asks showback whether a ledger entry may carry tags. nil: it may. *ResourceTagsBelowFloorError: it definitely may
// not (404, or no resourceTags). Any other error: showback could not be asked. capabilities is the whole answer: another one is another
// showback, which may take what this one refused.
func (c *Client) CheckResourceTags(ctx context.Context) (capabilities string, err error) {
	var raw json.RawMessage
	err = c.do(ctx, http.MethodGet, "/v1/capabilities", nil, &raw)
	var perm *PermanentError
	if errors.As(err, &perm) && perm.Status == http.StatusNotFound {
		return "", &ResourceTagsBelowFloorError{Detail: "HTTP 404"}
	}
	if err != nil {
		return "", err
	}
	var caps struct {
		ResourceTags bool `json:"resourceTags"`
	}
	if err := json.Unmarshal(raw, &caps); err != nil {
		return "", fmt.Errorf("showback capabilities: unexpected answer: %w", err)
	}
	if !caps.ResourceTags {
		return string(raw), &ResourceTagsBelowFloorError{Detail: "resourceTags is not announced"}
	}
	return string(raw), nil
}
