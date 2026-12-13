# Changelog

## 0.4.1 (unreleased)

- Chart: `collector.enabled` (default `true`, so existing installs render the same). `false` leaves
  out everything that belongs only to the OpenStack collector (Deployment, Service,
  ServiceAccount, RBAC and reader-store namespace, integrity and health Alerts, child-kubeconfig
  Kyverno policy) so the host meter can be installed alone. The values only the collector reads are
  then not required. Both `collector.enabled` and `hostMeter.enabled` false fails the render.

- The host meter meters sandbox run namespaces (`bp-sbx-<runId>`, label `krateo.io/sandbox-run-id`)
  under the tenant stamped on them, and attributes their usage to the blueprint only when the
  namespace's `krateo.io/chart-digest` equals the blueprint record's `approved.digest`. An absent,
  malformed or different digest is billed as `_unattributed` and counted in
  `host_meter_sandbox_refused_total{reason=absent|malformed|mismatch}`, once per namespace and
  reason. Tenant namespaces are unchanged. See `docs/host-meter.md`.

- The record id now follows showback 0.4.0: `deterministicID(source, org, tenant, blueprint,
  resourceId, metric, windowStart)`, with the source first. The collector posts with
  `cmp-usage-collector` and the host meter with `host-meter`, and each id is derived from the
  source its record carries. Requires showback >= 0.4.0.
- Record ids differ from 0.4.0's (the source is now part of the hash), so windows already
  collected by 0.4.0 are not replaced when re-collected: they are stored again under the new id.

## 0.4.0

Breaking.

- The collector Deployment's selector now includes `app.kubernetes.io/component: collector`, so
  the collector, the host meter and the index writer select disjoint pods. A Deployment's selector
  is immutable: **delete the collector Deployment before upgrading** (for example
  `kubectl -n <ns> delete deployment <release>-cmp-usage-collector`); the upgrade recreates it.
  The Service already selects the collector only.
- Added the host meter (`hostMeter.enabled`, off by default) and the blueprint image index writer
  (`hostMeter.indexWriter.enabled`, off by default); see `docs/host-meter.md`.
- The host meter reads the kubelets directly (`nodes/stats get`, certificate verified against the
  cluster CA), never through `nodes/proxy`.
- The host meter's ServiceAccount needs a writer entry in showback (`source: host-meter`); see
  `docs/host-meter.md`.
