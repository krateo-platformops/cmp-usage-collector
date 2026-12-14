---
type: Log
title: cmp-usage-collector — log
description: Curated history of cmp-usage-collector and the decisions worth keeping.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [log, history]
timestamp: 2026-11-14T00:00:00Z
---

# Log

## 2026-12-14 — child reader replaces the host meter's tenant path

One loop reads each tenant child through the read-only credential its composition publishes
(`status.childAccess`) and posts compute rows, resource ledger revisions, observed totals and
heartbeats. The kubelet sampler, the host pod listing, the vcluster label logic, the platform digest
set, its writer and footprint, and the per-blueprint image attribution are removed; the sandbox
meter, the OpenStack adapter and the blueprint records stay. See [child-reader.md](child-reader.md).

## 2026-12-12 — index writer accepts `renderedWith: defaults+render-values`

The index writer admits a CompositionDefinition's `status.chartImages` when `renderedWith` is
`defaults` or `defaults+render-values` (a chart that ships its own render-only values file, which
the approved chart digest covers); every other value stays skipped, so a new value needs an
explicit opt-in. See [host-meter.md](host-meter.md).

## 2026-12-05 — host meter selectors disjoint; kubelet read directly

The meter reads each kubelet at `<InternalIP>:10250` (`nodes/stats get`) instead of through the API
server's node proxy: `nodes/proxy get` reaches the kubelet's exec. The collector Deployment's
selector gained `app.kubernetes.io/component: collector`, so the three Deployments' selectors are
disjoint. This is breaking for upgrades (immutable selector); see the CHANGELOG, collector 0.4.0.
`hostMeter.indexWriter.adapterBlueprints` was removed: the record will carry the metering mode.

## 2026-12-05 — host meter and blueprint image index writer

A second Deployment (`host-meter meter`, off by default) measures tenant pods on the host and
attributes each container to a blueprint by the image digest the kubelet pulled, joined on a
parent-side index of approved chart images; a third (`host-meter index-writer`, off by default)
builds that index, append-only, from a CompositionDefinition's `status.chartImages` and from
sandbox run namespaces, for the record's `approved.digest` only. Rows are `source=host-meter`;
blueprints whose index entry says `metering: adapter` are skipped. See [host-meter.md](host-meter.md).

## 2026-12-05 — `service` becomes `blueprint` (breaking)

The value the collector stamps on usage and health rows was always the blueprint's name
(`openstack`), so the field is renamed, with no alias:
- Config: `record.service` / `CMP_USAGE_COLLECTOR_SERVICE` / `-service` become `record.blueprint` /
  `CMP_USAGE_COLLECTOR_BLUEPRINT` / `-blueprint`. The chart schema refuses the old value key.
- Usage: `UsageRecord.blueprint` in the `POST /v1/usage` body. This needs a showback that accepts
  it (a showback with the rename refuses `service`), so showback is upgraded first or together.
- Health: `cmp.health_records.blueprint`, in the table and in its sorting key. The collector does not
  rebuild an existing table (its ClickHouse user holds only `INSERT, CREATE TABLE`, and that does not
  change): if `cmp.health_records` exists with the old `service` column, the bootstrap fails as
  `clickhouse_bootstrap` with a message naming the table, and changes nothing. An administrator migrates it
  once with the documented SQL (docs/usage.md, "Migrating an existing health table"; `health.MigrationSQL`):
  copy table from the DDL, `INSERT ... SELECT`, count check, `EXCHANGE TABLES`, drop. A new database or a
  migrated table needs nothing. No estate has a `cmp` database today.
- `record_id` is unchanged for both: the hash inputs and byte layout are the same, only the
  variables are renamed, and a test pins known values. The `_service` component name is unchanged.

## 2026-11-16 — health rows go to `cmp.health_records`, through a platform-provisioned principal

Agreed with observability, who owns the platform ClickHouse principals:
- krateo-observability provisions user `usage_collector` and database `cmp`, and generates its
  Secret `clickhouse-usage-collector-credentials` (keys `username`, `password`) inside the cluster,
  Helm-owned, the same way as the platform's other ClickHouse principals. The chart now defaults to that
  Secret, and nobody creates it by hand.
- The grant is `INSERT, CREATE TABLE ON cmp.health_records`. CREATE TABLE stays because the
  collector bootstraps its own schema. The dedicated database keeps contract tables apart from
  `default` (the collector's otel_* and `krateo_audit`), so the collector never needs
  CREATE DATABASE. Nothing read `default.health_records`, so moving it cost nothing.

## 2026-11-16 — the reader credential moves to the parent; per-child kubeconfig grant; daily rotation

Four decisions, each asked directly (design.md, "Decided"):

- **The reader credential is stored in the parent**, one Secret per installation in
  `reader.store.namespace` (default `cmp-usage-readers`, a namespace that holds nothing else).
  Routine collections and health evaluations read only it; the child kubeconfig is read only at
  bootstrap and rotation (`kubeconfig_reads_total`, zero in steady state). A dedicated namespace,
  because `create` on Secrets cannot be limited by name: there the grant is exactly what is
  needed, and the release namespace is refused. The child-side `krateo-usage-reader` Secret is no
  longer used; each installation bootstraps once on upgrade.
- **The kubeconfig grant is per child, generated by Kyverno**: `get` on `vc-<vcluster>` by name,
  in its host namespace, to the collector's ServiceAccount only. The cluster-wide
  `rbac.secretAccess: cluster` and the `namespaced` list are gone; `kyverno` (default) or `none`.
  Kyverno's background controller gets, by aggregation, what generating it requires. The policy is
  not yet proven on a cluster (kind has no Kyverno; the kind proof creates the same grant by hand).
- **Rotation is daily** (`reader.rotationPeriod: 24h`, was 720h): a new domain is covered within
  a day.
- **Capacity stays unread under the reader** (accepted as implemented); if needed later, host-side.

## 2026-11-14 — OpenTelemetry 1.47 with its slog bridge

- **The otel modules and the slog bridge move together.** otel 1.47 turns `go.opentelemetry.io/otel/log`
  into a stable 1.x module, and `contrib/bridges/otelslog` v0.8.0 (pulled in by
  provider-runtime's logging package) does not compile against it (`undefined: log.KeyValue`).
  The bump takes otel/trace, otel/metric and otel/log to 1.47.0 and the bridge to v0.21.0, the
  bridge release that requires otel/log 1.47.0. This replaces dependabot #4, which moved trace on its own.

## 2026-11-01 — reader credential and integrity cross-check

- **Collect with a read-only Keystone user.** The collector bootstraps `krateo-usage-reader` (role
  `reader`, inherited to every project of every domain) with the admin openrc once, stores it in
  the child, and collects with it. The admin openrc is read again only when the reader is
  missing, refused (401) or due for rotation (720h). The reader's call matrix against the 2025.1
  default policies is in [design.md](design.md#the-readers-call-matrix); capacity is admin-only, so
  it is no longer written.
- **Host-side integrity cross-check.** Measured CPU/memory of a child's compute pods
  (metrics-server) against the reported usage, with explicit thresholds and a debounce, and a
  platform Alert. A flag, never a billing change.
- Proven on kind (`hack/kind/e2e-kind.sh`, 45 checks passed, 1m windows, kind-sized thresholds):
  bootstrap once then reader only (one admin authentication per Keystone over 6+ windows), the
  call matrix, re-bootstrap of a broken reader, capacity forbidden, bob flagged on all three
  compute checks from measured usage while honest alice was not, the Alert admitted by the
  alert-provider 0.2.56 CRD. Not proven: a real OpenStack 2025.1, VM accounting on a real compute
  node, the Alert firing in HyperDX.

## 2026-11-01 — first version

- **The parent collects.** OpenStack runs per tenant in a child vcluster; the OpenStack
  blueprint's emitter stamps the Keystone project name as tenant and runs where the tenant is
  admin. The CMP collects from the parent instead and stamps the tenant from the host namespace
  label.
- **Credential: the vcluster kubeconfig** to read the installation's openrc (option A in
  [design.md](design.md)); a dedicated read-only Keystone user is the planned hardening.
- **Capacity rows carry the tenant**: showback's API refuses an empty tenant.
- **No zero for the unmeasured**, unlike the emitter's best-effort defaults.
- Proven on kind with real vcluster 0.36.0, showback 0.1.3 and ClickHouse 26.8
  (`hack/kind/e2e-kind.sh`, 29 checks passed on 2026-11-01, kind v1.36.1, 1m windows). Not
  proven there: a real OpenStack (a fake answers the same calls), the CI-built image (the
  locally built binary ran in the same distroless base), a NetworkPolicy-enforcing CNI.
