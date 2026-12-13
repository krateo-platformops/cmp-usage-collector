---
type: Configuration
title: cmp-usage-collector — configuration
description: Every chart value of cmp-usage-collector, the environment variable it maps to, and its default.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [configuration, helm, values]
timestamp: 2026-11-01T00:00:00Z
---

# Configuration

The chart (`helm/cmp-usage-collector`, schema-validated) maps values to `CMP_USAGE_COLLECTOR_*`
environment variables; every variable is also a flag of the binary (`--help`).

| Value | Env | Default | Meaning |
|---|---|---|---|
| `showback.url` | `SHOWBACK_URL` | (required) | showback base URL |
| `showback.tokenAudience` | (projected volume) | `showback` | audience of the ServiceAccount token the collector sends to showback as `Authorization: Bearer`; must equal showback's `auth.audience`. The chart projects it (`expirationSeconds: 3600`) at `/var/run/secrets/showback/token` (`SHOWBACK_TOKEN_FILE`); the collector re-reads the file on every request, because the kubelet rotates it |
| `record.org` | `ORG` | `default` | `UsageRecord.org` |
| `record.blueprint` | `BLUEPRINT` | `openstack` | `UsageRecord.blueprint` and the health rows' `blueprint`; the price list is keyed on it. Renamed from `record.service` / `SERVICE`: the old value key is refused by the chart schema, the old variable is ignored |
| `record.source` | `SOURCE` | `cmp-usage-collector` | `UsageRecord.source` |
| `collection.interval` | `INTERVAL` | `5m` | the usage window; **must equal** the OpenStack chart's `serviceContract.usage.interval` (the price list prices one sample per window) |
| `collection.tick` | `TICK` | `30s` | how often incomplete windows are attempted |
| `collection.perChildTimeout` | `PER_CHILD_TIMEOUT` | `90s` | bound for one installation's collection |
| `collection.httpTimeout` | `HTTP_TIMEOUT` | `15s` | per request (child API, OpenStack, showback) |
| `collection.capacity` | `CAPACITY` | `tenant` | capacity rows: `tenant` (stamped with the child's tenant) or `off` |
| `child.keystoneService` | `KEYSTONE_SERVICE` | `keystone-api` | child Service marking an installation |
| `child.openrcSecret` | `OPENRC_SECRET` | `keystone-keystone-admin` | admin openrc in the installation's namespace; read only to bootstrap or rotate the reader |
| `child.kubeconfigSecretPrefix` | `KUBECONFIG_SECRET_PREFIX` | `vc-` | vcluster kubeconfig Secret prefix |
| `child.kubeconfigSecretKey` | `KUBECONFIG_SECRET_KEY` | `config` | its key |
| `child.clusterDomain` | `CHILD_CLUSTER_DOMAIN` | `cluster.local` | cluster domain inside children |
| `child.openstackInterface` | `OPENSTACK_INTERFACE` | `internal` | catalog interface |
| `hostClusterDomain` | `HOST_CLUSTER_DOMAIN` | `cluster.local` | parent cluster domain |
| `controller.debug` | `DEBUG` | `false` | debug logs |
| `controller.leaderElection` | `LEADER_ELECTION` | `true` | only the leader collects |
| `rbac.secretAccess` | – | `kyverno` | how a child's kubeconfig `vc-<vcluster>` is granted: `kyverno` (a ClusterPolicy generates a per-child Role with `get` by name and its RoleBinding, in the child's host namespace) or `none` (bind it yourself). No cluster-wide option |
| `rbac.kyverno.trigger` | – | `composition.krateo.io` / `Vcluster` / `vclusters` | the object marking one child (matched at every API version), named after the vcluster |
| `rbac.kyverno.aggregateToBackgroundController` | – | `true` | aggregate into Kyverno's background controller what generation needs: read the trigger, manage Roles/RoleBindings, `get` Secrets (required of a subject that grants it) |
| `reader.username` | `READER_USERNAME` | `krateo-usage-reader` | the read-only Keystone user bootstrapped in every installation |
| `reader.domainId` | `READER_DOMAIN_ID` | `default` | its domain |
| `reader.role` | `READER_ROLE` | `reader` | the role granted on every domain, inherited to all projects |
| `reader.rotationPeriod` | `READER_ROTATION_PERIOD` | `24h` | rotate when older (also re-grants every domain, so new domains are covered within a day); `0s` = only when missing or refused |
| `reader.store.namespace` | `READER_STORE_NAMESPACE` | `cmp-usage-readers` | parent namespace holding only the reader credentials (one Secret per installation); the collector gets `get, create, update` on Secrets there. The release namespace is refused |
| `reader.store.createNamespace` | – | `true` | create that namespace with the release |
| `integrity.enabled` | `INTEGRITY` | `true` | the host-side cross-check |
| `integrity.computeSelectors` | `INTEGRITY_COMPUTE_SELECTORS` | `application=nova,component=compute;application=libvirt` | compute pods (any selector matches) |
| `integrity.storageSelector` | `INTEGRITY_STORAGE_SELECTOR` | `""` (check off) | PVCs backing block storage |
| `integrity.busyCores` | `INTEGRITY_BUSY_CORES` | `1.0` | `instances_zero_compute_busy` |
| `integrity.cpuRatio` / `cpuSlackCores` | `INTEGRITY_CPU_RATIO` / `_CPU_SLACK_CORES` | `1.5` / `1.0` | `vcpu_underreported` |
| `integrity.memRatio` / `memSlackMiB` | `INTEGRITY_MEM_RATIO` / `_MEM_SLACK_MIB` | `1.5` / `2048` | `ram_underreported` |
| `integrity.storageTolerance` | `INTEGRITY_STORAGE_TOLERANCE` | `0.1` | `storage_exceeds_backing` |
| `integrity.consecutiveWindows` | `INTEGRITY_CONSECUTIVE_WINDOWS` | `3` | windows in a row before a flag |
| `alert.enabled` | – | `true` | render the platform Alert (needs the alert-provider CRDs) |
| `alert.namespace` | – | `krateo-system` | where the Alert lives |
| `alert.serviceName` | – | `cmp-usage-collector` | the log `ServiceName` the Alert matches |
| `alert.interval` / `alert.threshold` | – | `1h` / `6` | flag lines per interval at or above which it fires (`thresholdType: above` is `>=`; the threshold must be at least 1) |
| `health.enabled` | `HEALTH` | `true` (binary: `false`) | emit the service contract's health rows ([design.md](design.md#health)) |
| `health.interval` | `HEALTH_INTERVAL` | `1m` | the health window: the OpenStack chart's `serviceContract.health.interval`; whole seconds, at least 10s |
| `health.tick` | `HEALTH_TICK` | `15s` | how often a window not yet written is attempted (and a failed write retried) |
| `health.perChildTimeout` | `HEALTH_PER_CHILD_TIMEOUT` | `30s` | bound for one installation's evaluation (catalog + probes) |
| `health.probeTimeout` | `HEALTH_PROBE_TIMEOUT` | `5s` | per-operation timeout of each endpoint probe (the emitter's) |
| `health.concurrency` | `HEALTH_CONCURRENCY` | `8` | installations evaluated at once |
| `health.expectedComponents` | `HEALTH_EXPECTED` (`type[\|type]=marker,…`) | identity=keystone-api, image=glance-api, compute=nova-api, placement=placement-api, network=neutron-server, volumev3\|block-storage=cinder-api, orchestration=heat-api | components expected when the marker Service exists in the installation's namespace (`""`: always); absent from the catalog = `Critical` |
| `health.clickhouse.url` | `HEALTH_CLICKHOUSE_URL` | `http://krateo-clickstack-clickhouse-clickhouse-headless.krateo-system.svc:8123` | ClickHouse HTTP interface |
| `health.clickhouse.database` / `table` | `HEALTH_CLICKHOUSE_DATABASE` / `_TABLE` | `default` / `health_records` | plain identifiers |
| `health.clickhouse.bootstrapTable` | `HEALTH_CLICKHOUSE_BOOTSTRAP` | `true` | create the table when missing (the emitter's DDL) |
| `health.clickhouse.existingSecret` | `HEALTH_CLICKHOUSE_USERNAME` / `_PASSWORD` (secretKeyRef) | **required** while health is on | Secret in the release namespace with the collector's **own** ClickHouse user (`usernameKey`/`passwordKey`, default `username`/`password`); never `default`, refused at start |
| `health.alert.enabled` / `interval` / `threshold` | – | `true` / `15m` / `5` | the platform Alert `<release>-health-writes` on `cmp.health.write_failed` log lines |

## The collector's ClickHouse user

krateo-observability provisions it, like every platform ClickHouse principal: user
`usage_collector`, the database `cmp`, and the grant

```sql
GRANT INSERT, CREATE TABLE ON cmp.health_records TO usage_collector
```

and nothing else. Its Secret `clickhouse-usage-collector-credentials` (keys `username`,
`password`) is generated inside the cluster by that chart and owned by Helm, so the password is
never seen outside the cluster. **Never create that Secret by hand**: a pre-made Secret under that
name collides with Helm's ownership. The collector reads only `username` and `password`; the
`password_sha256_hex` key is ClickHouse's own.

`CREATE TABLE` is used only while `bootstrapTable` is on: the collector creates its own table,
because the schema belongs to its producer. The collector never needs `CREATE DATABASE`.
Never grant on `default.*`: that includes `default.krateo_audit`.

Logs are OTel-shaped JSON on stderr (provider-runtime `logging.NewOTelHandler`). The container
runs as UID 65532 with a read-only root filesystem and no capabilities.

## Collector on or off

| Value | Env | Default | Meaning |
|---|---|---|---|
| `collector.enabled` | | `true` | Deploy the OpenStack usage collector: its Deployment, Service, ServiceAccount, RBAC, the integrity and health Alerts and the child-kubeconfig Kyverno grant. `false` renders none of it, and the values only it reads (`child`, `reader`, `integrity`, `alert`, `health`, `rbac`, `serviceAccount`, `replicaCount`, `resources`) are not required. |

At least one of `collector.enabled` and `hostMeter.enabled` must be true: with both false the render
fails, as there is nothing to deploy. For the host meter alone set `collector.enabled=false` and
`hostMeter.enabled=true`; `showback.url` stays required. The host meter's ServiceAccount is
`<fullname>-host-meter` (`cmp-usage-collector-host-meter` for a release named `cmp-usage-collector`).

## Host meter

Off by default; see [host-meter.md](host-meter.md). `record.org` and `showback.url` are shared with
the collector. Environment variables are prefixed `CMP_USAGE_COLLECTOR_`.

| Value | Env | Default | Meaning |
|---|---|---|---|
| `hostMeter.enabled` | | `false` | Deploy the meter (own read-only ServiceAccount). |
| `hostMeter.source` | `HOST_METER_SOURCE` | `host-meter` | `UsageRecord.source`. |
| `hostMeter.interval` | `HOST_METER_INTERVAL` | `5m` | Window; must equal the price list's. |
| `hostMeter.tick` | `HOST_METER_TICK` | `30s` | Sampling period inside a window. |
| `hostMeter.grace` | `HOST_METER_GRACE` | `30s` | A window is written this long after it ends. |
| `hostMeter.maxLate` | `HOST_METER_MAX_LATE` | `10m` | Retry limit of a window the host could not be read for, then a counted gap. |
| `hostMeter.metrics` | `HOST_METER_METRICS` | all four | Emitted metrics: `compute.cpu`, `compute.memory`, `storage.pvc`, `blueprint.active`. |
| `hostMeter.platformBlueprint` | `HOST_METER_PLATFORM_BLUEPRINT` | `platform` | Index entry whose digests are metered as `_platform`. |
| `hostMeter.dryRun` | `HOST_METER_DRY_RUN` | `false` | Compute and log, post nothing. |
| `hostMeter.rollout.namespace`, `.name` | `HOST_METER_ROLLOUT_NAMESPACE`, `_NAME` | `krateo-system`, `blueprint-rollout` | The blueprint rollout ConfigMap (read-only, by name): grants and `<name>.tested-digest`. |
| `hostMeter.index.namespace` | `HOST_METER_INDEX_NAMESPACE` | `krateo-blueprint-records` | Records and index namespace. |
| `hostMeter.indexWriter.enabled` | | `false` | Deploy the index writer (own ServiceAccount, the only one with write on the index). |
| `hostMeter.indexWriter.serviceAccount.name` | | `cmp-usage-collector-index-writer` | Fixed name (not release-derived); the writer's username is `system:serviceaccount:<release namespace>:<name>`. |
| `hostMeter.indexWriter.interval` | `INDEX_WRITER_INTERVAL` | `15s` | Poll period. |
| `hostMeter.indexWriter.compositionDefinitions` | `INDEX_WRITER_COMPOSITION_DEFINITIONS` | `true` | Read `status.chartImages`. |
| `hostMeter.indexWriter.platform.enabled` | `INDEX_WRITER_PLATFORM_ENABLED` | `false` | The platform source: feed the `hostMeter.platformBlueprint` entry from a status field projected onto one object, with no record (see [host-meter.md](host-meter.md#the-platform-entry)). Adds a Role with `get` on that one resource name. |
| `hostMeter.indexWriter.platform.object.group`, `.resource` | `INDEX_WRITER_PLATFORM_SOURCE_GROUP`, `_RESOURCE` | `composition.krateo.io`, `installers` | API group and resource (plural) of the object. Never empty: the binary exits at start when either is empty with the source enabled. |
| `hostMeter.indexWriter.platform.object.version` | `INDEX_WRITER_PLATFORM_SOURCE_VERSION` | none | API version of the object. Required when enabled: no default and no discovery, because the served version of a composition can change per release and an unqualified read can hit an old one. |
| `hostMeter.indexWriter.platform.object.namespace`, `.name` | `INDEX_WRITER_PLATFORM_SOURCE_NAMESPACE`, `_NAME` | none | The object read, uncached. Required when enabled; admission (a CEL rule on the CRD core-provider generates), the schema and the binary refuse an empty value. |
| `hostMeter.indexWriter.platform.statusPath` | `INDEX_WRITER_PLATFORM_SOURCE_STATUS_PATH` | `status.platformImages` | Dotted path of `{digests, pods, missingImageID}` on the object. |
| `hostMeter.indexWriter.platform.alert.enabled`, `.interval`, `.threshold` | | `true`, `1h`, `30` | The Alert `<release>-platform-stale` (in `alert.namespace`, for `alert.serviceName`) on the log marker `cmp.index.platform_stale`, logged once a minute while the source is stale: `threshold` lines within `interval`. `threshold` must be at least 1. |
| `hostMeter.platformFootprint.enabled` | `HOST_METER_PLATFORM_FOOTPRINT_ENABLED` | `false` | Flag a tenant whose `_platform` usage exceeds `factor` x the expected footprint. A signal only: it never changes what is billed. |
| `hostMeter.platformFootprint.cpuCores`, `.memoryGiB` | `HOST_METER_PLATFORM_FOOTPRINT_CPU_CORES`, `_MEMORY_GIB` | `0`, `0` | Expected `_platform` usage of one tenant. Must be above 0 when enabled (no default: size it from a healthy tenant); the render and the binary refuse otherwise. |
| `hostMeter.platformFootprint.factor` | `HOST_METER_PLATFORM_FOOTPRINT_FACTOR` | `1.5` | Multiple of the expected footprint above which a tenant is flagged. |
| `hostMeter.platformFootprint.alert.enabled`, `.interval`, `.threshold` | | `true`, `1h`, `3` | The Alert (in `alert.namespace`, for `alert.serviceName`) on the log marker: `threshold` flagged tenant-windows within `interval`. `threshold` must be at least 1. |
## Authorizing the collector in showback

showback refuses writes without a valid token (`401`) and from a caller that is not mapped to the
source it sends (`403`). Its values must list this release's ServiceAccount, with the `source`
every record of this collector carries (`record.source`, default `cmp-usage-collector`; the
health rows go to ClickHouse and are not affected):

```yaml
# showback values
auth:
  writers:
    - user: system:serviceaccount:<release-namespace>:<serviceAccount.name>   # default name: cmp-usage-collector
      sources: [cmp-usage-collector]                                          # = record.source
```

Without that entry the collector's writes fail with `401`/`403` (a permanent refusal: counted and
reported, not retried in a loop). Changing `record.source` requires the same change there.
