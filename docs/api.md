---
type: API
title: cmp-usage-collector — API
description: What the collector reads (parent and child objects, OpenStack calls), what it writes (showback UsageRecords, ClickHouse health rows), and its /metrics and /status endpoints.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [api, usagerecord, metrics]
timestamp: 2026-11-01T00:00:00Z
---

# API

## Reads

| Where | What |
|---|---|
| parent | Namespaces labelled `krateo.io/tenant=true`; Services labelled `vcluster.loft.sh/managed-by` (cached); the installation's reader credential in `<reader.store.namespace>` (one `get`, uncached, every collection; **writes** it on bootstrap and rotation); Secret `vc-<vcluster>` (one `get`, uncached, only to bootstrap or rotate); with integrity: the child's Pods, PVCs and `metrics.k8s.io` PodMetrics in its host namespace (uncached list, once per window) |
| child API (only to bootstrap or rotate) | Secret `<openrcSecret>`; nothing written |
| Keystone, as the reader | `POST /v3/auth/tokens` (unscoped, then one project-scoped token per project), `GET /v3/auth/projects` |
| Keystone, as admin (bootstrap only) | `POST /v3/auth/tokens`, `GET /v3/roles?name=`, `GET /v3/users?name=&domain_id=`, `POST /v3/users` or `PATCH /v3/users/{id}`, `GET /v3/domains`, `PUT /v3/OS-INHERIT/domains/{d}/users/{u}/roles/{r}/inherited_to_projects` |
| Nova (reader, project token) | `GET /limits`; `GET /os-hypervisors/statistics` (403 to a reader: capacity not written) |
| Cinder (reader, project token) | `GET /os-quota-sets/<project>?usage=True`; `GET /scheduler-stats/get_pools?detail=True` (403 to a reader) |
| Neutron (reader, project token) | `GET /v2.0/floatingips?project_id=<project>` |
| the probe, after each bootstrap | the matrix in [design.md](design.md#the-readers-call-matrix), including the admin-only reads it must be refused |
| Keystone, as the reader (health, every window) | `POST /v3/auth/tokens` (unscoped), `GET /v3/auth/projects`, `POST /v3/auth/tokens` scoped to the first project: its catalog |
| every catalog endpoint of the interface (health) | one **unauthenticated** `GET` of the advertised URL (redirects followed onto the child's own Services only) |

## Writes: showback `POST /v1/usage`

One JSON array per installation and attempt, of showback's `UsageRecord`:

| Field | Value |
|---|---|
| `recordId` | showback's `deterministicID(source, org, tenant, blueprint, resourceId, metric, windowStart)` (showback >= 0.4.0) |
| `org`, `blueprint`, `source` | from configuration (`record.blueprint`) |
| `tenant` | the child's host namespace label `krateo.io/tenant-user` |
| `resourceId` | Keystone project id; capacity: `<vcluster>/<namespace>/hypervisors` or `…/cinder-pools` |
| `metric`, `unit` | `instances.count` count, `vcpu.used` cores, `ram.used` MiB, `storage.used` GiB, `floating_ips.count` count, `vcpu.capacity` cores, `ram.capacity` MiB, `storage.capacity` GiB |
| `windowStart`, `windowEnd` | the aligned window |
| `tags` | the project's Keystone tags split on `:`, plus `cmp.krateo.io/child` (vcluster) and, per project, `cmp.krateo.io/openstack-project` (project name); collector keys win |

## Writes: ClickHouse `cmp.health_records`

One `INSERT INTO <database>.<table> FORMAT JSONEachRow` per health window, as the collector's own
ClickHouse user; the table is created with the emitter's DDL when missing
([design.md](design.md#health)).

| Column | Value |
|---|---|
| `record_id` | sha256 over NUL-terminated (org, tenant, blueprint, component, window start RFC3339), first 32 hex (unchanged by the rename of the column) |
| `org`, `blueprint` | `record.org`, `record.blueprint` |
| `tenant` | the CMP tenant (host namespace label `krateo.io/tenant-user`) |
| `component` | a catalog service type (`identity`, `image`, `compute`, …), or `_service` |
| `status` | `OK`, `Warning`, `Critical`, `Unknown` |
| `reason` | `http <code>`, `timeout`, `URLError`, `RemoteDisconnected`, `ConnectionResetError`, `expected (child Service …) but absent from the catalog (…)`, `catalog unavailable: …`, `not probed: …`; `_service`: `worst of components`; with several installations of one tenant, prefixed `<vcluster>/<namespace>: ` |
| `checked_at` | the evaluation time, `YYYY-MM-DD HH:MM:SS` UTC |

## `/metrics` (port 8080)

| Metric | Labels |
|---|---|
| `cmp_usage_collector_collections_total` | tenant, namespace, vcluster, result (`success`, `partial`, `failed`) |
| `cmp_usage_collector_failures_total` | tenant, namespace, vcluster, reason (`kubeconfig_missing`, `child_unreachable`, `credential_missing`, `openstack_auth`, `openstack_unreachable`, `partial`, `showback_unreachable`, `showback_refused`) |
| `cmp_usage_collector_window_gaps_total` | tenant, namespace, vcluster, kind (`missed`, `partial`) |
| `cmp_usage_collector_records_posted_total` | tenant, namespace, vcluster |
| `cmp_usage_collector_last_success_timestamp_seconds` | tenant, namespace, vcluster |
| `cmp_usage_collector_namespaces_skipped_total` | namespace, reason |
| `cmp_usage_collector_discovery_errors_total` | – |
| `cmp_usage_collector_credential_mode` | tenant, namespace, vcluster, mode (`reader`, `admin-bootstrap`, `failed`): 1 for the current one |
| `cmp_usage_collector_admin_credential_reads_total` | tenant, namespace, vcluster, cause (`missing`, `invalid`, `rotation`) |
| `cmp_usage_collector_kubeconfig_reads_total` | tenant, namespace, vcluster, cause: the child opened (its kubeconfig read), at bootstrap and rotation only |
| `cmp_usage_collector_reader_bootstraps_total` | tenant, namespace, vcluster, cause |
| `cmp_usage_collector_reader_call_allowed` | tenant, namespace, vcluster, call (the probed matrix: 1/0) |
| `cmp_usage_collector_reader_forbidden_total` | tenant, namespace, vcluster, call (403 during collection) |
| `cmp_usage_collector_integrity_host` | tenant, namespace, vcluster, signal (`compute_pods`, `compute_cpu_cores`, `compute_mem_mib`, `compute_cpu_request_cores`, `compute_mem_request_mib`, `backing_pvc_gib`) |
| `cmp_usage_collector_integrity_reported` | tenant, namespace, vcluster, metric (`instances`, `vcpu_used`, `ram_used_mib`, `storage_used_gib`) |
| `cmp_usage_collector_integrity_flagged` | tenant, namespace, vcluster, check |
| `cmp_usage_collector_integrity_implausible_windows_total` | tenant, namespace, vcluster, check |
| `cmp_usage_collector_integrity_errors_total` | tenant, namespace, vcluster |
| `cmp_usage_collector_health_writes_total` | result (`success`, `failed`), reason (`clickhouse_unreachable`, `clickhouse_refused`, `clickhouse_bootstrap`, `discovery_failed`) |
| `cmp_usage_collector_health_rows_written_total` | – |
| `cmp_usage_collector_health_last_write_timestamp_seconds` | – |
| `cmp_usage_collector_health_window_gaps_total` | – (windows that ended without a successful write) |
| `cmp_usage_collector_health_status` | tenant, component, status: 1 for each component's status in the last written window |
| `child_reader_tag_values_dropped_total` | reason (`too_long`, `invalid`): a value of a configured tag label that is not a valid tag value, left out of the row (host-meter child-reader; once per composition per poll) |
| `cmp_usage_collector_waiting_for_showback_capability` | capability (`usagePieces`, `usagePieceEpoch`, `usageSamples`): 1 while the process is up but not ready, waiting for showback to announce it (nothing is posted meanwhile); exported as 0 from the first scrape. Alert: staying 1 |
| `cmp_usage_collector_lease_tenure_unestablished_total` | – (host-meter only: sandbox and child reader modes. **Once per lease acquisition** by this process that has no epoch to stamp on its usage records, not per post. Those records are rated unfenced; exported as 0 from the first scrape. Alert: `increase(cmp_usage_collector_lease_tenure_unestablished_total[15m]) > 0`) |
| `cmp_usage_collector_health_catalog_unavailable_total` | tenant, namespace, vcluster, reason (`kubeconfig_missing`, `child_unreachable`, `credential_missing`, `openstack_auth`, `openstack_unreachable`) |

## `/status` (port 8080)

`{"installs": [{tenant, hostNamespace, vcluster, installNamespace, window, complete, posted,
attempts, lastResult, lastReason, lastError, lastSuccess, records, gaps, credential,
bootstrapCause, lastBootstrap, readerRotatedAt, readerCalls[], overprivileged[], forbidden[],
projects, integrityWindow, hostSignals, integrity[]}], "health": {interval, window, written,
attempts, lastResult, lastReason, lastError, lastWrite, rows, gaps, tenants: [{tenant, service,
installs[], components[{component, status, reason}]}]}}`. No credential. `integrity[]` carries,
per check, the host value, the reported value and the limit it was compared with.

## Writes: the platform Alert

`observability.krateo.io/v1alpha1` `Alert` `<release>-integrity` in `alert.namespace` (see
[design.md](design.md#integrity-cross-check)), and `<release>-health-writes` on failed health
writes (see [design.md](design.md#health)).
