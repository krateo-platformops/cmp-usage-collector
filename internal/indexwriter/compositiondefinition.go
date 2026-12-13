package indexwriter

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var compositionDefinitionList = schema.GroupVersionKind{Group: "core.krateo.io", Version: "v1alpha1", Kind: "CompositionDefinitionList"}

// acceptedRenderedWith is the set of status.chartImages.renderedWith values whose images the
// index admits. "defaults" is the chart rendered with its own default values;
// "defaults+render-values" adds the render-only values file that ships inside the chart package
// (Chart.yaml annotation krateo.io/render-values), so the approved chart digest covers it too.
// Any other value, including an empty one, is skipped: a new value needs an explicit opt-in here.
var acceptedRenderedWith = map[string]struct{}{
	"defaults":               {},
	"defaults+render-values": {},
}

// CompositionDefinitions reads status.chartImages of the CompositionDefinitions. The blueprint
// a definition belongs to is its krateo.io/blueprint label, else its name. A cluster that does
// not serve the CRD, or a definition that has no status.chartImages yet (the field is being
// added to core-provider), yields nothing for it.
type CompositionDefinitions struct {
	Reader client.Reader
}

// ChartImages implements ChartImagesSource.
func (c *CompositionDefinitions) ChartImages(ctx context.Context) (map[string][]ChartImages, error) {
	l := &unstructured.UnstructuredList{}
	l.SetGroupVersionKind(compositionDefinitionList)
	if err := c.Reader.List(ctx, l); err != nil {
		if meta.IsNoMatchError(err) {
			return nil, nil
		}
		return nil, err
	}
	out := map[string][]ChartImages{}
	for _, it := range l.Items {
		ci, ok := parseChartImages(it.Object)
		if !ok {
			continue
		}
		if _, ok := acceptedRenderedWith[ci.RenderedWith]; !ok {
			continue
		}
		name := it.GetLabels()["krateo.io/blueprint"]
		if name == "" {
			name = it.GetName()
		}
		out[name] = append(out[name], ci)
	}
	return out, nil
}

// parseChartImages reads status.chartImages of one CompositionDefinition object. ok is false
// when the field is absent. It does not judge renderedWith: the caller does.
func parseChartImages(obj map[string]any) (ChartImages, bool) {
	raw, found, err := unstructured.NestedMap(obj, "status", "chartImages")
	if err != nil || !found {
		return ChartImages{}, false
	}
	ci := ChartImages{}
	ci.ChartDigest, _, _ = unstructured.NestedString(raw, "chartDigest")
	ci.RenderedWith, _, _ = unstructured.NestedString(raw, "renderedWith")
	imgs, _, _ := unstructured.NestedSlice(raw, "images")
	for _, i := range imgs {
		m, ok := i.(map[string]any)
		if !ok {
			continue
		}
		ref, _ := m["ref"].(string)
		dg, _ := m["digest"].(string)
		ci.Images = append(ci.Images, ImageRef{Ref: ref, Digest: dg})
	}
	return ci, true
}
