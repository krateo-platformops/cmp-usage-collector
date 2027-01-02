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
| `collection.perChildTimeout` | `PER_CHILD_TIMEOUT` | `90s` | bound for one installation's collection; at most a third of `collection.interval` is used |
| `collection.concurrency` | `CONCURRENCY` | `8` | installations asked at once (1 to 64); up to four times as many that do not answer are asked beside them ([design.md](design.md#installations-are-asked-independently)) |
| `collection.httpTimeout` | `HTTP_TIMEOUT` | `15s` | per request (child API, OpenStack, showback) |
| `collection.fillMaxAge` | `FILL_MAX_AGE` | `168h` | how far back windows without figures are filled ([design.md](design.md#windows-filled-afterwards)); `0s`: never, at most `744h` |
| `collection.deletedServersKept` | `DELETED_SERVERS_KEPT` | (empty) | how long OpenStack keeps deleted servers before a job archives or purges them; `1s` where it takes all of them whatever their age; empty: no such job. **Set it where one runs**: a filled window is called complete only if every server of that time is still listed |
| `collection.gapAlert` `{enabled, interval, missed}` | (Alerts) | `true`, `30m`, `3` | the Alerts on windows without figures; rendered only where the cluster serves the Alert kind |
| `collection.capacity` | `CAPACITY` | `tenant` | capacity rows: `tenant` (stamped with the child's tenant) or `off` |
| `collection.resourceRecords.enabled` | `RESOURCE_RECORDS` | `false` | one record per server, volume, snapshot and floating IP, with its own tags ([design.md](design.md#tags-instance-and-single-resources)). Before a rollback, see [usage.md](usage.md#records-per-resource) |
| `collection.resourceRecords.maxPerTenant` | `RESOURCE_RECORDS_MAX` | `300` | most resources of one tenant with records of their own (1 to 5000). Planning figure for showback's store, windows of 5 minutes, usage and rated records together: a project with 300 resources, 100 of them servers, makes 145,440 records and about 15 MB a day, about 6 GB in 13 months; with the setting off a project makes 1,440 records and 0.15 MB a day, about 60 MB in 13 months. Measured with made-up records in completely merged tables; more and longer tags take more |
| `collection.resourceRecords.metadataTagKeys` | `METADATA_TAG_KEYS` | `[]` | the metadata keys of servers, volumes and snapshots that are tags; nothing else is taken from metadata |
| `collection.resourceRecords.publishedTagKeys` `{namespace, name, key}` | `PUBLISHED_TAG_KEYS` (`namespace/name/key`) | none (`key`: `keys`) | a ConfigMap of this cluster with more such keys, separated by commas or blanks; a Role gives `get` on it alone |
| `child.instanceResource` | `INSTANCE_RESOURCE` | `openstacks.composition.krateo.io` | the kind of the blueprint instance an installation belongs to, `<plural>.<group>` |
| `child.keystoneService` | `KEYSTONE_SERVICE` | `keystone-api` | child Service marking an installation |
| `child.openrcSecret` | `OPENRC_SECRET` | `keystone-keystone-admin` | admin openrc in the installation's namespace; read only to bootstrap or rotate the reader |
| `child.kubeconfigSecretPrefix` | `KUBECONFIG_SECRET_PREFIX` | `vc-` | vcluster kubeconfig Secret prefix |
| `child.kubeconfigSecretKey` | `KUBECONFIG_SECRET_KEY` | `config` | its key |
| `child.clusterDomain` | `CHILD_CLUSTER_DOMAIN` | `cluster.local` | cluster domain inside children |
| `child.openstackInterface` | `OPENSTACK_INTERFACE` | `internal` | catalog interface |
| `hostClusterDomain` | `HOST_CLUSTER_DOMAIN` | `cluster.local` | parent cluster domain |
| `controller.debug` | `DEBUG` | `false` | debug logs |
| `controller.leaderElection` | `LEADER_ELECTION` | `true` | only the leader collects |
| `rbac.secretAccess` | – | `kyverno` | how a child's kubeconfig `vc-<vcluster>` is granted: `kyverno` (a GeneratingPolicy generates a per-child Role with `get` by name and its RoleBinding, in the child's host namespace) or `none` (bind it yourself). No cluster-wide option |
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
| `health.concurrency` | `HEALTH_CONCURRENCY` | `8` | installations evaluated at once; those that do not answer have slots of their own |
| `health.expectedComponents` | `HEALTH_EXPECTED` (`type[\|type]=marker,…`) | identity=keystone-api, image=glance-api, compute=nova-api, placement=placement-api, network=neutron-server, volumev3\|block-storage=cinder-api, orchestration=heat-api | components expected when the marker Service exists in the installation's namespace (`""`: always); absent from the catalog = `Critical` |
| `health.clickhouse.url` | `HEALTH_CLICKHOUSE_URL` | `http://krateo-clickstack-clickhouse-clickhouse-headless.krateo-system.svc:8123` | ClickHouse HTTP interface |
| `health.clickhouse.database` / `table` | `HEALTH_CLICKHOUSE_DATABASE` / `_TABLE` | `default` / `health_records` | plain identifiers |
| `health.clickhouse.bootstrapTable` | `HEALTH_CLICKHOUSE_BOOTSTRAP` | `true` | create the table when missing (the emitter's DDL) |
| `health.clickhouse.existingSecret` | `HEALTH_CLICKHOUSE_USERNAME` / `_PASSWORD` (secretKeyRef) | **required** while health is on | Secret in the release namespace with the collector's **own** ClickHouse user (`usernameKey`/`passwordKey`, default `username`/`password`); never `default`, refused at start |
| `health.clickhouse.tls.caBundle {configMap, key}` | `HEALTH_CLICKHOUSE_CA_FILE` | empty (`key` defaults to `ca.crt`) | a CA to trust **in addition to** the system roots, for an `https://` ClickHouse URL; the ConfigMap is mounted as a directory and the file is read again for every new connection, so a changed CA needs no restart (each CA has its own connection pool, so a connection that was open when the file changed ends with its request and is not reused; the private transport ignores `HTTP_PROXY`/`HTTPS_PROXY`); a file that is missing, unreadable or without a certificate refuses the start, and one that goes bad later keeps the last good CA and is logged once |
| `health.clickhouse.tls.serverName` | `HEALTH_CLICKHOUSE_SERVER_NAME` | empty | the name the server certificate must carry when it is not the host of the URL; setting it or a CA with an `http://` URL is refused |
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

At least one of `collector.enabled`, `hostMeter.enabled` and `childReader.enabled` must be true: with
all false the render fails, as there is nothing to deploy. For the sandbox meter alone set
`collector.enabled=false` and `hostMeter.enabled=true`; `showback.url` stays required. The sandbox meter's
ServiceAccount is `<fullname>-host-meter` (`cmp-usage-collector-host-meter` for a release named
`cmp-usage-collector`).

## Sandbox meter

Off by default; see [host-meter.md](host-meter.md). `record.org` and `showback.url` are shared with
the collector. Environment variables are prefixed `CMP_USAGE_COLLECTOR_`.

| Value | Env | Default | Meaning |
|---|---|---|---|
| `hostMeter.enabled` | | `false` | Deploy the sandbox meter (own read-only ServiceAccount). |
| `hostMeter.source` | `HOST_METER_SOURCE` | `host-meter` | `UsageRecord.source` (also of the child reader's compute rows). |
| `hostMeter.interval` | `HOST_METER_INTERVAL` | `5m` | Window; must equal the price list's. |
| `hostMeter.tick` | `HOST_METER_TICK` | `30s` | Sampling period inside a window. |
| `hostMeter.grace` | `HOST_METER_GRACE` | `30s` | A window is written this long after it ends. |
| `hostMeter.maxLate` | `HOST_METER_MAX_LATE` | `10m` | Retry limit of an unwritable window, then a counted gap. |
| `hostMeter.metrics` | `HOST_METER_METRICS` | all three | Emitted metrics: `compute.cpu`, `compute.memory`, `storage.pvc`. |
| `hostMeter.dryRun` | `HOST_METER_DRY_RUN` | `false` | Compute and log, post nothing. |
| `hostMeter.index.namespace` | `HOST_METER_INDEX_NAMESPACE` | `krateo-blueprint-records` | Where the blueprint records live. |
| `hostMeter.index.enabled` | `HOST_METER_INDEX_ENABLED` | `true` | `false`: the records are never read and no right on them is created; every run is `_unattributed`, and a run of an adapter-metered blueprint is counted twice. |

## Child reader

Off by default; see [child-reader.md](child-reader.md). The render with `childReader.enabled=false` has
none of it. `record.org`, `showback.url` and `hostMeter.source` are shared. The ServiceAccount is
`<fullname>-child-reader`.

| Value | Env | Default | Meaning |
|---|---|---|---|
| `childReader.enabled` | | `false` | Deploy the child reader. |
| `childReader.poll`, `.jitter` | `CHILD_READER_POLL`, `_JITTER` | `60s`, `10s` | Period of one child's snapshot, and the random delay added to each. |
| `childReader.concurrency` | `CHILD_READER_CONCURRENCY` | `4` | Snapshots running at once. |
| `childReader.timeout` | `CHILD_READER_TIMEOUT` | `20s` | Timeout of each request to a child API server. |
| `childReader.refresh` | `CHILD_READER_REFRESH` | `1m` | How often the children, MeterDefinitions and blueprint records are re-read. |
| `childReader.interval`, `.grace`, `.maxLate` | `HOST_METER_INTERVAL`, `_GRACE`, `_MAX_LATE` | `5m`, `90s`, `10m` | The compute window (must equal the price list's), when it is written, and the retry limit. |
| `childReader.composition.group`, `.kind`, `.resource` | `CHILD_READER_COMPOSITION_KIND` | `composition.krateo.io`, `SelfserviceKrateo`, `selfservicekrateoes` | The parent composition that publishes `status.childAccess`; `resource` is its RBAC plural. Versions are discovered. |
| `childReader.platformNamespaces`, `.platformNamespace`, `.platformBlueprint` | `CHILD_READER_PLATFORM_NAMESPACES` (comma-separated), `_NAMESPACE`, `_BLUEPRINT` | `[krateo-system, kyverno, kube-system]`, unset, `selfservice-krateo` | The child namespaces whose pods are the child composition itself (the child platform's own), and their blueprint. The legacy single `platformNamespace`, when set, is added to the list (union, never a replacement); to drop a default, set `platformNamespaces` explicitly. The list is non-empty, unique DNS-1123 labels. |
| `childReader.index.namespace` | `HOST_METER_INDEX_NAMESPACE` | `krateo-blueprint-records` | Where the blueprint records live. |
| `childReader.index.enabled` | `HOST_METER_INDEX_ENABLED` | `true` | `false`: the records are never read and no right on them is created, so their namespace need not exist. Every composition Kind is `_unattributed`, and none is known to be metered by an adapter: what an adapter meters is then counted twice. |
| `childReader.alert.enabled` / `interval` / `threshold` | – | `true` / `15m` / `5` | the Alert `<release>-read-refused` on `cmp.usage.read_refused` log lines; rendered only where the cluster serves the Alert kind |
| `childReader.platformPrograms.selectors` | `CHILD_READER_PLATFORM_SELECTORS` (JSON list) | `[]` | label selectors of the programs that run for a child on this cluster, in its composition namespace; counted on the child's platform line |
| `childReader.orderTags.enabled` | `CHILD_READER_ORDER_TAG_KEYS` (`namespace/name/key`) | `false` | the labels of an order as tags on its costs, for the keys of the ConfigMap `collection.resourceRecords.publishedTagKeys` names (required then; adds `get` on that one ConfigMap). Tags on ledger entries need showback 0.17.0 or later ([child-reader.md](child-reader.md#tags-of-an-order-childreaderordertagsenabled-off-by-default)) |
| `childReader.useFigures` | `CHILD_READER_USE_FIGURES` | `"off"` | figures of use: `off` (requests only, not asked for), `report` (read and shown, requests billed), `bill` (larger of request and use) |
| `childReader.useCeiling.cpu` / `memory` | `CHILD_READER_USE_CEILING_CPU` / `_MEMORY` | `""` | the most a container without a limit is counted as using; required for `bill` |
| `childReader.figuresAlert.enabled` / `interval` / `threshold` | – | `true` / `1h` / `30` | the Alert `<release>-figures-missing`; only where `useFigures` is not `off` |
| `childReader.dryRun` | `HOST_METER_DRY_RUN` | `false` | Compute and log, post nothing. |
| `childReader.secretAccess` | | `kyverno` | `kyverno`: a GeneratingPolicy generates, per tenant namespace, a Role with `get` on the Secret the composition names (`resourceNames`) and its RoleBinding. `none`: nothing is granted. No cluster-wide option. |
| `childReader.kyverno.aggregateToBackgroundController` | | `true` | Aggregate what the generation needs into Kyverno's background controller. |
| `childReader.networkPolicy.enabled` | | `false` | Limit the reader's egress to DNS, `kubeAPI.to`, `showback.to` and `childAPI.to`. Requires `childAPI.to` (refused by the render and by admission otherwise). |
| `childReader.networkPolicy.kubeAPI`, `.showback`, `.childAPI` | | `to: []`, ports `[443, 6443]`, `[8080]`, `[443, 6443, 8443]` | NetworkPolicy peers (`ipBlock`, `namespaceSelector`, `podSelector`) and TCP ports. |

showback must authorize the reader as a writer for the sources `host-meter` and `ledger-reader`.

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

## Slots and memory

`collection.concurrency`, `samples.concurrency` and `health.concurrency` are separate. Each slot allows
up to four more for installations that do not answer, so the billing loop waits for at most 40 at once by
default. One that is waited for takes about 58 KiB (measured, upper bound).

## One-minute samples

`samples.enabled` (collector `CMP_USAGE_COLLECTOR_SAMPLES`, child reader `CMP_USAGE_COLLECTOR_HOST_METER_SAMPLES`, flag `--samples`)
turns on a monitoring series beside the billing window: one-minute utilization posted to showback's `POST /v1/samples`, which showback
stores apart from the billing tables and never rates. The billing window (`HOST_METER_INTERVAL`, `collection.interval`) is unchanged and
must still equal the price list's window.

- Child reader: the same polls, folded into one-minute windows; only whole minutes are posted (a minute covered in pieces by two holders of
  the sampling lease, or only partly sampled, is skipped and counted, never filled in). Rows: the tenant's total per metric (no
  composition) and each composition's sum.
- OpenStack collector: a second loop, once a minute, reads `instances.count`, `vcpu.used`, `ram.used`, `storage.used` and
  `floating_ips.count` with the reader credential only and posts the tenant's sum over its projects. It never bootstraps or rotates the
  credential and never reads the admin credential: without a usable reader credential it writes nothing and counts `no_reader`. A read
  that failed for any project writes nothing (`partial`). Capacity is not sampled.
- Metrics: `child_reader_samples_posted_total`, `child_reader_samples_skipped_total{reason}`, `cmp_usage_collector_samples_posted_total`,
  `cmp_usage_collector_samples_skipped_total{reason}` (`late`: not read within its minute).
- Start-up: a showback that does not (yet) announce `usageSamples` in `GET /v1/capabilities` (older, samples off there, or rolled at the
  same time) does not stop the process. The child reader stays up, not ready (`/readyz` answers 503, `/healthz` keeps answering) and posts
  nothing; the OpenStack collector keeps writing its billing window and only its sample loop and its readiness wait. Both ask again with a
  jittered backoff (2s growing to 30s), log one line when they start waiting and one when they go on, and set
  `cmp_usage_collector_waiting_for_showback_capability{capability="usageSamples"}` to 1 meanwhile (alert on it staying 1). A showback
  that cannot be asked at all (down, a refusal, an unreadable token file) is retried for 30s and then logged as an error, as before; it is
  never waited for. Showback must also have `SAMPLES_RETENTION_DAYS` set (it answers 503 otherwise).

## Lease epoch

With `lease.enabled` (the default), the child reader and the sandbox meter send their tenure of the Lease on every usage record (`piece_epoch`: the Lease's `leaseTransitions` at the instant they acquired it,
`piece_lease`: `<namespace>/<name>`, and `piece_lease_at`: the Lease's creation time), so showback can fence billing: where two pieces of one series and window overlap (a holder
frozen past `lease.duration` finishing a poll after its successor took over), the older tenure is rated only for what the newer one does not cover. Tenures are ordered by (creation,
epoch), so a Lease deleted and recreated stays ahead of a holder from before it, and are compared only within one Lease. If the Lease's creation time cannot be read, or it is not
recorded as held by this process, no tenure is sent (the records are rated unfenced) and the `lease acquired` log line says so. The process checks `GET /v1/capabilities` for `usagePieceEpoch` at start and, on a definite no (showback
older than 0.13.3), stays up and not ready until showback announces it (see [One-minute samples](#one-minute-samples) for the wait), so the rollout keeps the old pods. The epoch is in the `lease acquired` log line. Without a Lease nothing is sent.
