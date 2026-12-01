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

- **showback ingress**: add the collector to `assembly/showback/tenant-view/05-showback-ingress.yaml`
  (namespace `krateo-system`, pod label `app.kubernetes.io/name: cmp-usage-collector`). Without it,
  on a cluster that enforces NetworkPolicy, every post fails and is counted as
  `showback_unreachable`.
- **usage sources**: `assembly/showback/config/usage-sources.yaml` should describe OpenStack as
  posted through the API with the CMP tenant and `recordSource: cmp-usage-collector`.

## Watch it

```sh
kubectl -n krateo-system get --raw /api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/status | jq
kubectl -n krateo-system get --raw /api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/metrics | grep ^cmp_usage
```

- `cmp_usage_collector_window_gaps_total{kind="missed"}`: windows with no record for a child.
  Alert on it: those windows are missing from the tenant's costs.
- `cmp_usage_collector_failures_total{reason=…}`: why (see [api.md](api.md)).
- `cmp_usage_collector_last_success_timestamp_seconds`: staleness per child.
- `cmp_usage_collector_credential_mode{mode="reader"}` should be 1 for every child in steady
  state, and `cmp_usage_collector_admin_credential_reads_total` and
  `cmp_usage_collector_kubeconfig_reads_total` should grow only on rotation (daily). A
  growing `cause="invalid"` means something keeps breaking the reader.
- `cmp_usage_collector_health_writes_total{result="failed"}` and `/status` `health.lastReason`:
  health rows not reaching ClickHouse (`clickhouse_unreachable`, `clickhouse_refused`: user or
  grants, `clickhouse_bootstrap`); the `<release>-health-writes` Alert fires on it.
  `cmp_usage_collector_health_status{tenant,component="_service"}` is each tenant's current health.
- `cmp_usage_collector_integrity_flagged{check}`: a tenant's report is implausible against its
  host-side use. Look at `/status` `integrity` and `hostSignals` before acting. A flag never
  changes a bill.
