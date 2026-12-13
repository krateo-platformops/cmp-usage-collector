package indexwriter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

// DefaultPlatformStatusPath is where the platform images are published on the source object.
const DefaultPlatformStatusPath = "status.platformImages"

// platformDigestRE is the only shape of digest the platform source admits.
var platformDigestRE = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

// PlatformImages is the shape read from the source object's status path:
//
//	{digests: ["sha256:..." ...], pods: <int>, missingImageID: <int>}
//
// Digests holds only what passed validation; Invalid counts what was dropped. MissingImageID is
// the number of containers whose pod reported no imageID: when above zero the list is partial.
type PlatformImages struct {
	Digests        []string
	Pods           int64
	MissingImageID int64
	Invalid        int
	// Stale is true when the object's status.unrefreshedFields lists the last segment of the
	// status path: the projecting controller kept an old value because its pass failed or yielded
	// nothing, so the field is not what the platform runs now.
	Stale bool
}

// PlatformSource yields the platform images. It returns nil when there is nothing to read (the
// object, its CRD or the field is absent); a read failure is an error. Neither ever wipes the entry.
type PlatformSource interface {
	PlatformImages(ctx context.Context) (*PlatformImages, error)
}

// PlatformObject reads one named namespaced object, by exact group/version/resource and an
// uncached get, and the platform images from a dotted status path on it. Nothing about the object
// is assumed beyond that path: any kind a controller projects the field onto will do.
type PlatformObject struct {
	Client                      dynamic.Interface
	Group, Version, Resource    string
	Namespace, Name, StatusPath string
}

// Validate reports a missing required field: the group, version, resource, namespace and name are
// all needed (the chart defaults the group and the resource, the binary does not rely on it).
func (p *PlatformObject) Validate() error {
	var missing []string
	for _, f := range []struct{ n, v string }{{"group", p.Group}, {"version", p.Version}, {"resource", p.Resource}, {"namespace", p.Namespace}, {"name", p.Name}} {
		if strings.TrimSpace(f.v) == "" {
			missing = append(missing, f.n)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("platform source needs %s", strings.Join(missing, ", "))
	}
	if len(p.path()) < 1 {
		return errors.New("platform source status path is empty")
	}
	return nil
}

func (p *PlatformObject) path() []string {
	sp := p.StatusPath
	if sp == "" {
		sp = DefaultPlatformStatusPath
	}
	return strings.Split(sp, ".")
}

// PlatformImages implements PlatformSource.
func (p *PlatformObject) PlatformImages(ctx context.Context) (*PlatformImages, error) {
	gvr := schema.GroupVersionResource{Group: p.Group, Version: p.Version, Resource: p.Resource}
	u, err := p.Client.Resource(gvr).Namespace(p.Namespace).Get(ctx, p.Name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, errPlatformObjectMissing
		}
		return nil, err
	}
	raw, found, err := unstructured.NestedMap(u.Object, p.path()...)
	if err != nil || !found {
		return nil, errPlatformFieldAbsent
	}
	out := &PlatformImages{Stale: p.unrefreshed(u), Pods: intOf(raw["pods"]), MissingImageID: intOf(raw["missingImageID"])}
	list, _, _ := unstructured.NestedSlice(raw, "digests")
	seen := map[string]struct{}{}
	for _, v := range list {
		s, ok := v.(string)
		if !ok || !platformDigestRE.MatchString(s) {
			out.Invalid++
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out.Digests = append(out.Digests, s)
	}
	sort.Strings(out.Digests)
	return out, nil
}

// unrefreshed reports whether status.unrefreshedFields names the field's forPath, the last segment
// of the status path. It is read defensively: absent, not a list, or non-string items mean not stale.
func (p *PlatformObject) unrefreshed(u *unstructured.Unstructured) bool {
	path := p.path()
	forPath := path[len(path)-1]
	list, ok, err := unstructured.NestedSlice(u.Object, "status", "unrefreshedFields")
	if err != nil || !ok {
		return false
	}
	for _, v := range list {
		if s, ok := v.(string); ok && s == forPath {
			return true
		}
	}
	return false
}

func intOf(v any) int64 {
	switch n := v.(type) {
	case int64:
		return n
	case int:
		return int64(n)
	case float64:
		return int64(n)
	}
	return 0
}

// setKey is the index key of one digest set: the sha256 of the sorted, comma-joined digests. The
// source carries no chart digest, so the set's own digest names it; an unchanged set maps to the
// same key and writes nothing.
func setKey(digests []string) string {
	h := sha256.Sum256([]byte(strings.Join(digests, ",")))
	return "sha256:" + hex.EncodeToString(h[:])
}

// platformAdmission is what the platform source may add.
type platformAdmission struct {
	key    string
	images map[string]struct{}
}

// PlatformStaleMarker is the fixed marker of the stale log line; the platform Alert counts it
// (templates/platform-stale-alert.yaml). Keep it stable.
const PlatformStaleMarker = "cmp.index.platform_stale"

// DefaultStaleRepeat is how often the marker line is repeated while the source stays stale, so a
// sustained condition keeps an interval/threshold Alert firing (one line per minute, the host
// meter's window).
const DefaultStaleRepeat = time.Minute

// setStale sets the gauge and logs. A transition to stale logs the marker line at once and every
// staleRepeat while it lasts; a transition back logs once. Passes in between are silent.
func (w *Writer) setStale(stale bool, why string) {
	v := 0.0
	if stale {
		v = 1
	}
	w.Metrics.platformStale.Set(v)
	now := time.Now()
	if w.Now != nil {
		now = w.Now()
	}
	repeat := w.StaleRepeat
	if repeat <= 0 {
		repeat = DefaultStaleRepeat
	}
	switch {
	case stale && (!w.staleKnown || !w.staleLast || now.Sub(w.staleLogged) >= repeat):
		w.staleLogged = now
		w.Log.Info(fmt.Sprintf("%s reason=%q previous platform entry kept", PlatformStaleMarker, why))
	case !stale && w.staleKnown && w.staleLast:
		w.Log.Info("platform source is fresh again")
	}
	w.staleKnown, w.staleLast = true, stale
}

// platform reads the source. Absence of the object or the field, an empty list and a failed read
// all leave the previous entry exactly as it is: they are logged (once per change) and counted in
// index_writer_platform_reads_total{result}, never turned into a write.
func (w *Writer) platform(ctx context.Context) (*platformAdmission, error) {
	pi, err := w.Platform.PlatformImages(ctx)
	switch {
	case errors.Is(err, errPlatformObjectMissing):
		w.Metrics.platformReads.WithLabelValues("object_missing").Inc()
		w.setStale(true, "object not found")
		w.skipOnce("platform source: object not found; previous platform entry kept")
		return nil, nil
	case errors.Is(err, errPlatformFieldAbsent):
		w.Metrics.platformReads.WithLabelValues("field_absent").Inc()
		w.setStale(true, "status field absent")
		w.skipOnce("platform source: status field absent; previous platform entry kept")
		return nil, nil
	case err != nil:
		w.Metrics.platformReads.WithLabelValues("error").Inc()
		return nil, err
	}
	if pi.Stale {
		// The value is what the controller kept from an earlier pass: already indexed, not written again.
		w.Metrics.platformReads.WithLabelValues("stale").Inc()
		w.setStale(true, "status.unrefreshedFields lists the field")
		return nil, nil
	}
	w.setStale(false, "")
	if pi.Invalid > 0 {
		w.Metrics.refused.WithLabelValues("platform_invalid_digest").Add(float64(pi.Invalid))
		w.skipOnce(fmt.Sprintf("platform source: %d entries are not sha256 digests and were dropped", pi.Invalid))
	}
	w.Metrics.platformMissing.Set(float64(pi.MissingImageID))
	if pi.MissingImageID > 0 {
		w.Log.Info("platform source is partial: containers without an imageID", "missingImageID", pi.MissingImageID, "pods", pi.Pods)
	}
	if len(pi.Digests) == 0 {
		w.Metrics.platformReads.WithLabelValues("empty").Inc()
		w.skipOnce("platform source: no valid digests; previous platform entry kept")
		return nil, nil
	}
	w.Metrics.platformReads.WithLabelValues("ok").Inc()
	a := &platformAdmission{key: setKey(pi.Digests), images: map[string]struct{}{}}
	for _, d := range pi.Digests {
		if blueprintindex.ValidDigest(d) {
			a.images[d] = struct{}{}
		}
	}
	return a, nil
}

var (
	errPlatformObjectMissing = errors.New("platform object not found")
	errPlatformFieldAbsent   = errors.New("platform status field absent")
)

// skipOnce logs a skip reason when it changes, not on every 15 s pass.
func (w *Writer) skipOnce(msg string, kv ...any) {
	key := fmt.Sprint(msg, kv)
	if w.lastSkip == key {
		return
	}
	w.lastSkip = key
	w.Log.Info(msg, kv...)
}
