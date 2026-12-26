---
type: Runbook
title: cmp-usage-collector — release
description: How a bare-semver tag ships the collector image and its chart, both stamped from the tag.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [release, ci, oci]
timestamp: 2026-11-01T00:00:00Z
---

# Release

1. Merge to `main` (CI: `test`, `lint-docs`, `security`).
2. In a pull request, move the entries of `## Unreleased` in `CHANGELOG.md` under `## x.y.z` (keep the empty `## Unreleased`).
   CI fails once a release tag has no such section (`hack/changelog-check`).
3. Tag `x.y.z` (bare semver) on `main`.
4. `release-image.yaml` builds and pushes `ghcr.io/krateo-platformops/cmp-usage-collector:x.y.z`,
   checks the binary starts, and warns if the package is not anonymously pullable.
5. `release-tag.yaml` stamps `CHART_VERSION` in `Chart.yaml` and `values.yaml` with `x.y.z` and
   pushes `oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector:x.y.z`.
6. `release-notes.yaml` writes the release notes.

Chart version, `appVersion` and image tag are one number by construction. Nothing is built or
pushed by hand. A new GHCR package starts private; the release logs say so.

## The generated CRD check

The chart is installed as a composition: core-provider compiles `values.schema.json` into the CRD that
admits the composition's custom resources, and its generator keeps authored `x-kubernetes-validations`
(CEL) and plain structural keywords but drops `if`/`then`/`else` and most `oneOf`/`anyOf`/`allOf`
it cannot express as CEL. helm still enforces those at render time, after admission. A constraint that must
refuse a custom resource at admission therefore needs a CEL rule next to its JSON-schema form.

`crdgen-kind` (`hack/crdgen-live.sh`) generates the CRD from the working-tree chart with core-provider's own
generator at the tag in `hack/crdgen/core-provider.version` (keep it at the version the platform runs),
fails on a dropped-constraint warning that `hack/crdgen/covered-warnings.txt` does not account for (each
entry says what enforces the constraint instead), applies the CRD on a disposable kind cluster and sends the
custom resources of `hack/crdgen/cases.py`. A planted control, the same schema without the CEL rule, must
let the invalid ones through. Run only in CI.
