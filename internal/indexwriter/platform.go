package indexwriter

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/krateo-platformops/cmp-usage-collector/internal/blueprintindex"
)

var compositionDefinition = schema.GroupVersionKind{Group: "core.krateo.io", Version: "v1alpha1", Kind: "CompositionDefinition"}

// PlatformRenderedWith is the only renderedWith value the platform source accepts: the chart
// rendered with the render-only values file that ships inside the chart package, so the chart
// digest the entry is keyed on covers the image list too.
const PlatformRenderedWith = "defaults+render-values"

// PlatformSource yields the chart images of the one CompositionDefinition that stands for the
// platform. It returns nil when there is nothing to read yet (no such definition, no CRD, no
// status.chartImages).
type PlatformSource interface {
	PlatformImages(ctx context.Context) (*ChartImages, error)
}

// PlatformCD reads status.chartImages of one named CompositionDefinition, with the reader it is
// given (the writer's is uncached: a get on that one name, never a list).
type PlatformCD struct {
	Reader          client.Reader
	Namespace, Name string
}

// PlatformImages implements PlatformSource.
func (p *PlatformCD) PlatformImages(ctx context.Context) (*ChartImages, error) {
	u := &unstructured.Unstructured{}
	u.SetGroupVersionKind(compositionDefinition)
	if err := p.Reader.Get(ctx, client.ObjectKey{Namespace: p.Namespace, Name: p.Name}, u); err != nil {
		if apierrors.IsNotFound(err) || meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	ci, ok := parseChartImages(u.Object)
	if !ok {
		return nil, nil
	}
	return &ci, nil
}

// platformAdmission is what the platform source may add: the digest-bearing images of the
// definition, under its chart digest.
type platformAdmission struct {
	chartDigest string
	images      map[string]struct{}
}

// platform reads the platform source and applies the same rules as the CD source: the chart
// digest must be a sha256 digest, renderedWith exactly PlatformRenderedWith, and only images that
// carry a digest are taken (a tag is mutable and resolving it needs the registry).
func (w *Writer) platform(ctx context.Context) (*platformAdmission, error) {
	ci, err := w.Platform.PlatformImages(ctx)
	if err != nil {
		return nil, err
	}
	if ci == nil {
		return nil, nil
	}
	if ci.RenderedWith != PlatformRenderedWith {
		w.Metrics.refused.WithLabelValues("platform_rendered_with").Inc()
		w.skipOnce("platform source skipped: status.chartImages.renderedWith is not "+PlatformRenderedWith, "renderedWith", ci.RenderedWith, "chartDigest", ci.ChartDigest)
		return nil, nil
	}
	if !blueprintindex.ValidDigest(ci.ChartDigest) {
		w.Metrics.refused.WithLabelValues("platform_chart_digest").Inc()
		w.skipOnce("platform source skipped: status.chartImages.chartDigest is not a sha256 digest", "chartDigest", ci.ChartDigest)
		return nil, nil
	}
	a := &platformAdmission{chartDigest: ci.ChartDigest, images: map[string]struct{}{}}
	for _, im := range ci.Images {
		d := im.Digest
		if d == "" {
			d, _ = blueprintindex.ParseImageID(im.Ref)
		}
		if !blueprintindex.ValidDigest(d) {
			w.Metrics.refused.WithLabelValues("tag_only_image").Inc()
			continue
		}
		a.images[d] = struct{}{}
	}
	return a, nil
}

// skipOnce logs a skip reason when it changes, not on every 15 s pass.
func (w *Writer) skipOnce(msg string, kv ...any) {
	key := fmt.Sprint(msg, kv)
	if w.lastSkip == key {
		return
	}
	w.lastSkip = key
	w.Log.Info(msg, kv...)
}
