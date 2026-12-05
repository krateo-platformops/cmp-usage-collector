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
	if source == "" {
		source = DefaultSource
	}
	h := sha256.New()
	for _, p := range []string{source, org, tenant, blueprint, resourceID, metric, windowStart.UTC().Format(time.RFC3339Nano)} {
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
	body, err := json.Marshal(records)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/v1/usage", bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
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
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	switch {
	case resp.StatusCode == http.StatusAccepted || resp.StatusCode == http.StatusOK:
		return nil
	case resp.StatusCode >= 400 && resp.StatusCode < 500:
		return &PermanentError{Status: resp.StatusCode, Body: strings.TrimSpace(string(msg))}
	default:
		return fmt.Errorf("showback answered HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(msg)))
	}
}
