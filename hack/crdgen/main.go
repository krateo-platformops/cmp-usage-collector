//go:build crdgen

// Command crdgen turns a chart directory into the CustomResourceDefinition core-provider would serve for it.
//
// It is NOT built inside this repo. core-provider keeps its generator under internal/, which Go forbids any other
// module from importing, so hack/crdgen-live.sh copies this file into a checkout of core-provider at the pinned tag
// (hack/crdgen/core-provider.version) and runs it there. The calls are the ones core-provider's CompositionDefinition
// reconcile makes (internal/controllers/compositiondefinitions/schemadefaults.go, generatedFromChart):
//
//	chart.SpecSchema            the chart's values.schema.json (authored) and values.yaml
//	chart.ChartGroupVersionKind group / version / kind from Chart.yaml
//	generation.GenerateCRDWithWarnings   normalizeIntOrStringUnions + plumbing crdgen.GenerateWithDiagnostics
//	generation.ApplyValuesDefaults       schema defaults replaced by values.yaml, none added
//
// Usage: crdgen <chart-dir> <out.yaml> [<warnings.txt>]
//
package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/krateo-platformops/core-provider/internal/tools/chart"
	"github.com/krateo-platformops/core-provider/internal/tools/crd/generation"
	"sigs.k8s.io/yaml"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Fprintln(os.Stderr, "usage: crdgen <chart-dir> <out.yaml> [<warnings.txt>]")
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2], os.Args[3:]); err != nil {
		fmt.Fprintln(os.Stderr, "crdgen:", err)
		os.Exit(1)
	}
}

func run(chartDir, out string, rest []string) error {
	abs, err := filepath.Abs(chartDir)
	if err != nil {
		return err
	}
	fsys := os.DirFS(filepath.Dir(abs))
	root := filepath.Base(abs)

	gvk, err := chart.ChartGroupVersionKind(fsys, root)
	if err != nil {
		return err
	}
	spec, err := chart.SpecSchema(fsys, root, false)
	if err != nil {
		return err
	}
	if spec.ValuesErr != nil {
		return spec.ValuesErr
	}
	g, err := generation.GenerateCRDWithWarnings(spec.Bytes, gvk)
	if err != nil {
		return err
	}
	diffs := generation.ApplyValuesDefaults(g.CRD, spec.Values, spec.Bytes)

	b, err := yaml.Marshal(g.CRD)
	if err != nil {
		return err
	}
	if err := os.WriteFile(out, b, 0o644); err != nil {
		return err
	}
	var w strings.Builder
	for _, x := range g.Warnings {
		fmt.Fprintf(&w, "crdgen %s: %s\n", x.Kind, x.String())
	}
	for _, d := range diffs {
		fmt.Fprintf(&w, "values.yaml default refused: %s\n", d.Path)
	}
	if len(rest) > 0 {
		return os.WriteFile(rest[0], []byte(w.String()), 0o644)
	}
	fmt.Fprint(os.Stderr, w.String())
	return nil
}
