package indexwriter

import (
	"context"

	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var compositionDefinitionList = schema.GroupVersionKind{Group: "core.krateo.io", Version: "v1alpha1", Kind: "CompositionDefinitionList"}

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
		raw, found, err := unstructured.NestedMap(it.Object, "status", "chartImages")
		if err != nil || !found {
			continue
		}
		ci := ChartImages{}
		ci.ChartDigest, _, _ = unstructured.NestedString(raw, "chartDigest")
		ci.RenderedWith, _, _ = unstructured.NestedString(raw, "renderedWith")
		if ci.RenderedWith != "defaults" {
			continue
		}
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
		name := it.GetLabels()["krateo.io/blueprint"]
		if name == "" {
			name = it.GetName()
		}
		out[name] = append(out[name], ci)
	}
	return out, nil
}
