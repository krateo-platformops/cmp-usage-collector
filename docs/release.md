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
2. Tag `x.y.z` (bare semver) on `main`.
3. `release-image.yaml` builds and pushes `ghcr.io/krateo-platformops/cmp-usage-collector:x.y.z`,
   checks the binary starts, and warns if the package is not anonymously pullable.
4. `release-tag.yaml` stamps `CHART_VERSION` in `Chart.yaml` and `values.yaml` with `x.y.z` and
   pushes `oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector:x.y.z`.
5. `release-notes.yaml` writes the release notes.

Chart version, `appVersion` and image tag are one number by construction. Nothing is built or
pushed by hand. A new GHCR package starts private; the release logs say so.
