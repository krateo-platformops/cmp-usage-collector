---
type: Usage
title: cmp-usage-collector — usage
description: Prerequisites, installing the chart in the parent, the CMP configuration it needs around it, and how to watch collections and gaps.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [usage, install, operations]
timestamp: 2026-11-01T00:00:00Z
---

# Usage

## Prerequisites

- The parent runs showback 0.1.3 or later (its own chart) with the CMP price list loaded.
- Tenant children are vclusters (the `SelfserviceKrateo` blueprint) in namespaces labelled
  `krateo.io/tenant=true` and `krateo.io/tenant-user=<tenant>`.
- OpenStack in a child is OpenStack-Helm (the OpenStack blueprint): Service `keystone-api`, openrc
  Secret `keystone-keystone-admin` in the same namespace.
- The OpenStack blueprint's own contract emitter stays **off** in children (its records carry a
  different tenant and would count twice); this collector emits both usage and health.
- For health: the platform ClickHouse, and the collector's own ClickHouse user declared on it with
  `GRANT INSERT, CREATE TABLE ON cmp.health_records`, provisioned by krateo-observability with its
  Secret `clickhouse-usage-collector-credentials` (`health.clickhouse.existingSecret`) ([configuration.md](configuration.md#the-collectors-clickhouse-user)).
- Keystone has the default `reader` role (Keystone creates it at bootstrap since Rocky).
- For the integrity cross-check: metrics-server (`metrics.k8s.io`) in the parent. Without it, the
  check falls back to pod requests, which the tenant writes; see
  [design.md](design.md#integrity-cross-check).
- For the platform Alert: the alert-provider CRDs (`alert.enabled: false` otherwise).

## Install

```sh
helm install cmp-usage-collector oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector \
  --version <x.y.z> -n krateo-system \
  --set showback.url=http://showback.krateo-system.svc:8080
```

It must run in `krateo-system`: tenant namespaces admit ingress from there only.

## Around it (CMP assembly configuration)

- **showback ingress**: with showback's `networkPolicy.ingress.enabled`, each program of this chart
  that is on must be among its peers: namespace `krateo-system`, pod labels
  `app.kubernetes.io/name: cmp-usage-collector` and `app.kubernetes.io/component: collector`,
  `host-meter` or `child-reader`. The default peers of showback 0.18.3 and earlier have `collector`
  and `host-meter`; add `child-reader` in `networkPolicy.ingress.extraPeers`:

  ```yaml
  networkPolicy:
    ingress:
      extraPeers:
        - namespace: krateo-system
          podLabels:
            app.kubernetes.io/name: cmp-usage-collector
            app.kubernetes.io/component: child-reader
  ```

  Without its peer, on a cluster that enforces NetworkPolicy, a program's posts do not get through;
  the collector counts them as `showback_unreachable`.
- **usage sources**: `assembly/showback/config/usage-sources.yaml` should describe OpenStack as
  posted through the API with the CMP tenant and `recordSource: cmp-usage-collector`.

## Migrating an existing health table (`service` renamed `blueprint`)

The health table's column `service` is now `blueprint`, in the table and in its sorting key.
The collector creates the table when it is missing, but it never rebuilds an existing one: its
ClickHouse user holds only `INSERT, CREATE TABLE ON cmp.health_records`. If `cmp.health_records`
already exists with the old `service` column, the health bootstrap fails (`clickhouse_bootstrap`,
`/status` `health.lastReason`) with a message naming the table, and changes nothing. A new
database, or a table already migrated, needs nothing.

An administrator migrates it once. `service` is in the sorting key, so the column cannot be
renamed in place: create the copy, copy the rows (`record_id` is copied, not recomputed, so
re-delivery keeps deduplicating), check the counts, swap, drop. Run the statements in order, as a
ClickHouse user that can read and create and drop tables in `cmp` (not the collector's), and
stop the collector first (or accept that rows written in between stay in the old table, which is
dropped at the end). The second statement's check must show two equal numbers; if they differ,
do not continue, and drop `cmp.health_records__blueprint_mig` to start over.

```sql
-- 1. the new table, from the collector's own DDL (new column and sorting key)
CREATE TABLE cmp.health_records__blueprint_mig ( record_id String, org LowCardinality(String), tenant LowCardinality(String), blueprint LowCardinality(String), component LowCardinality(String), status Enum8('OK' = 1, 'Warning' = 2, 'Critical' = 3, 'Unknown' = 4), reason String, checked_at DateTime64(3, 'UTC') DEFAULT now64(3)) ENGINE = ReplacingMergeTree(checked_at) PARTITION BY toYYYYMM(checked_at) ORDER BY (org, tenant, blueprint, component, record_id);

-- 2. copy every row
INSERT INTO cmp.health_records__blueprint_mig (record_id, org, tenant, blueprint, component, status, reason, checked_at) SELECT record_id, org, tenant, service, component, status, reason, checked_at FROM cmp.health_records;

-- 3. check: old_rows and new_rows must be equal before going on
SELECT (SELECT count() FROM cmp.health_records FINAL) AS old_rows, (SELECT count() FROM cmp.health_records__blueprint_mig FINAL) AS new_rows;

-- 4. swap
EXCHANGE TABLES cmp.health_records AND cmp.health_records__blueprint_mig;

-- 5. drop the old table (now under the copy's name)
DROP TABLE cmp.health_records__blueprint_mig;
```

These statements are `health.MigrationSQL("cmp", "health_records")`; a test runs them against a
legacy table and checks that rows and record ids are preserved. For another database or table
name, substitute them. Then restart the collector: its bootstrap finds `blueprint` and writes.

## Records per resource

`collection.resourceRecords.enabled: true` gives every server, volume, snapshot and floating IP
records of its own, with its tags. A project's sum stays the same. Count the rows first: per window
(5 minutes) three for a server, one for each other resource and five for a project, so 300
resources, a third of them servers, make about 145,000 rows a day.

**Going back to a release without this setting** (0.14.2 or earlier):

1. set `collection.resourceRecords.enabled: false`;
2. wait until the next window has started and `/status` shows it `complete` (at most about 6 minutes);
3. roll back.

An earlier release writes the whole total on the project's record, next to the resources' records it
does not know. If you roll back without steps 1 and 2, the current window counts twice.

**What can be wrong by at most one window.** If the process is killed between sending a window and
noting that it was sent, the next one reads the window again. A resource deleted in between then
counts in that window next to the total read later. Every other restart leaves the window alone.

**Switched off while the waiting totals cannot be read.** A process that starts with the setting off
reads from the Secret `cuc-windows-<id>` whether its first window was already sent resource by
resource. While that Secret cannot be read, this one window is not sent, since it could count twice;
the log says so and it is tried again every tick. If that lasts until the window ends, the window is
missing (`window_gaps_total`). Every later window is sent.

**Do not run two collectors at once.** Only the leader collects (`controller.leaderElection`). Of
two processes that store waiting totals, one is refused and reads again; what they send twice has
the same record ids.

## Watch it

```sh
kubectl -n krateo-system get --raw /api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/status | jq
kubectl -n krateo-system get --raw /api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/metrics | grep ^cmp_usage
```

- `cmp_usage_collector_window_gaps_total{kind="missed"}`: windows with no record for a child.
  They are filled once OpenStack answers again. The Alert `<release>-windows-missed` counts them.
- `cmp_usage_collector_windows_open`: past windows still to be filled.
- `cmp_usage_collector_windows_filled_total{how=…}`: past windows per project and service, recorded in
  full (`complete`), with the least that is certain (`minimum`), or given up (`final`: missing from the
  costs). The Alert `<release>-windows-gap` fires on these last two. `unknown`: not filled, because
  another process or release may have measured them, for example after you went back to an earlier release
  and updated again. Whether they have figures is in showback's records.
- `cmp_usage_collector_failures_total{reason=…}`: why (see [api.md](api.md)).
- `cmp_usage_collector_last_success_timestamp_seconds`: staleness per child.
- `cmp_usage_collector_credential_mode{mode="reader"}` should be 1 for every child in steady
  state, and `cmp_usage_collector_admin_credential_reads_total` and
  `cmp_usage_collector_kubeconfig_reads_total` should grow only on rotation (daily); the second
  also when an Event is written (`cause="event"`) or an instance is looked up (`cause="instance"`). A
  growing `cause="invalid"` means something keeps breaking the reader.
- `cmp_usage_collector_parts_sent_whole_total`: totals recorded on their project without the tags of
  their resources, because those could not be read for 24 hours. No usage is missing, but it is not
  split and never will be. `cmp_usage_collector_held_parts` shows it building up.
- `cmp_usage_collector_parts_not_delivered_total`: held usage that is lost and missing from the costs
  (no room to keep it, or a stored content that does not decode). Alert on it.
- `cmp_usage_collector_instance{state="unknown"}`: the child cannot be asked for its `Openstack`
  object. The records are sent without the instance; with `collection.resourceRecords` the totals wait.
- `cmp_usage_collector_tags_not_sent`, `cmp_usage_collector_parts_over_limit` and
  `cmp_usage_collector_list_exceeds_total_total`: tags left out, totals kept whole because of
  `maxPerTenant`, and lists that added up to more than the project's total.
- `cmp_usage_collector_health_writes_total{result="failed"}` and `/status` `health.lastReason`:
  health rows not reaching ClickHouse (`clickhouse_unreachable`, `clickhouse_refused`: user or
  grants, `clickhouse_bootstrap`); the `<release>-health-writes` Alert fires on it.
  `cmp_usage_collector_health_status{tenant,component="_service"}` is each tenant's current health.
- `cmp_usage_collector_integrity_flagged{check}`: a tenant's report is implausible against its
  host-side use. Look at `/status` `integrity` and `hostSignals` before acting. A flag never
  changes a bill.
