---
type: Decision
title: cmp-usage-collector — sandbox meter
description: How the sandbox meter measures the sandbox run namespaces the platform creates and stamps on the host cluster, attributes a run to its blueprint only when the chart digest it carries is the approved one, and what it no longer does now that tenant children are read by the child reader.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [host-meter, sandbox, attribution, showback, blueprint, digest]
timestamp: 2026-12-14T00:00:00Z
---

# Sandbox meter

Tenant children are metered by the [child reader](child-reader.md). What remains of the host meter
is the sandbox runs: the platform (Kyverno's background controller) creates a namespace per run,
stamps it, and refuses every other identity the stamps, so the labels and annotations below are as
trustworthy as `krateo.io/tenant-user` is on a tenant namespace.

`host-meter sandbox` (the chart's `hostMeter.enabled`, off by default) is read-only: Namespaces, Pods and
PersistentVolumeClaims, and the blueprint record ConfigMaps. No Node, no kubelet, no Secret, no write.

## What is read

| Stamp | Meaning |
|---|---|
| label `krateo.io/sandbox-run-id` | Recognition rule: a namespace that carries it is a run namespace. |
| label `krateo.io/sandbox-blueprint` | The blueprint (record name) the run tests. |
| annotation `krateo.io/tenant-username` | The tenant the run's usage is reported under (a run without it is not metered). |
| annotation `krateo.io/chart-digest` | The chart digest the run installs, set at creation from the blueprint record and immutable. |

## Attribution

The run's usage is attributed to its blueprint only if the namespace's chart digest equals the
blueprint record's `approved.digest`. No digest, a malformed one (`absent`, `malformed`), another digest
or no approved digest to compare with (`mismatch`) is billed as `_unattributed`, never dropped; each
refusal is logged once per namespace and reason and counted in `host_meter_sandbox_refused_total`. A
blueprint whose record says `approved.metering: adapter` is skipped (its adapter is the bill).

## Quantities, window, ids

Per running pod, the sum of its regular containers' requests (init and ephemeral containers are not
billed); PVCs by bound capacity. There is no kubelet read any more, so the quantities are requests:
`basis=requests`. Windows are `hostMeter.interval` (default 5 minutes), time-weighted over the samples
taken `hostMeter.tick` apart, written `hostMeter.grace` after they end, never zero-filled, a counted gap
after `hostMeter.maxLate`. Rows: `compute.cpu`, `compute.memory`, `storage.pvc`; resource id
`<namespace>/<blueprint>` (storage: `.../<class>`); source `hostMeter.source` (default `host-meter`).
The record id is the one the previous meter wrote for the same key, so a window re-collected after an
upgrade replaces the first one. `blueprint.active` is gone.

## Showback authorization

The meter's ServiceAccount (`<fullname>-host-meter`) must be a writer for the source `host-meter`:

```yaml
# showback values
auth:
  writers:
    - user: system:serviceaccount:<release-namespace>:<fullname>-host-meter
      sources: [host-meter]
```

## Run it

`go test ./internal/sandbox/` (fake cluster, fake showback). The host cluster is never read for tenant
pods: a sandbox run namespace is the only thing this binary mode reads there.
