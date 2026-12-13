---
type: Decision
title: cmp-usage-collector — host meter and blueprint image index
description: How the host meter measures tenant pods on the host cluster and attributes each container to a blueprint by the image digest the kubelet pulled, the parent-side blueprint image index it joins on (ConfigMap shape, append-only rule), the index writer that builds it, and what the design does and does not prove.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [host-meter, index, attribution, showback, blueprint, digest]
timestamp: 2026-12-05T00:00:00Z
---

# Host meter and blueprint image index

Prices in showback are keyed `(blueprint, metric)`, and one tenant child holds compositions of
several blueprints. The collector's OpenStack path reports what a provider says; the host meter
reports what the **host** measures, and decides the blueprint from a fact the tenant cannot write.
It is `source=host-meter`, off by default (`hostMeter.enabled: false`), and never touches credits.
It can run alone: `collector.enabled=false` leaves the OpenStack collector out of the release
(see [configuration.md](configuration.md)).

## What is trusted

| Fact | Where it comes from | Why it can be trusted |
|---|---|---|
| tenant | label `krateo.io/tenant-user` of the host namespace | tenants cannot change namespace labels; a pod in a namespace without it is out of scope |
| blueprint | `status.containerStatuses[].imageID` (init containers too), looked up in the image index | written by the host kubelet; the tenant can only run an image, not relabel it |
| entitlement | the platform's blueprint rollout ConfigMap (read-only) | written by the platform, never by a tenant |
| quantity | pod and container timestamps times pod-spec requests; the kubelet's cumulative CPU counter and memory working set (`/stats/summary`); bound PVC capacity | host-measured |

Nothing read from inside the child (labels, annotations, names, namespaces) decides a blueprint.
The one thing taken from the tenant's compositions, a tenant claim (below), is a hint that can only
attribute a digest the global index knows nothing about, and only after the host has proven it ran
the digest in that tenant's namespace, for that composition. It is read from the parent; the
collector never opens a child cluster. Only the digest is used: tags and the `image` field are tenant-writable and mutable.

## Attribution, per container

For each started container of each pod in a tenant namespace:

1. The pod has no `vcluster.loft.sh/managed-by` label (the syncer sets it on every pod it syncs and
   overwrites a tenant label of that name): it is the child's host-side control plane, so
   `blueprint=_platform`.
2. The imageID's digest is looked up in the index, and only blueprints **granted to this tenant** count
   (stage `all`, or stage `selected` with the tenant listed in `<blueprint>.tenants`; stage `platform`, an
   unknown stage or no stage grant nothing). The platform entry and adapter-mode blueprints are not
   filtered by grants.
   - Not found, found only in blueprints the tenant does not hold, or no digest yet:
     `blueprint=_unattributed` (billed at the compute rate, no blueprint fee, never dropped).
   - Found in several blueprints' entries: the digest proves none of them, `_unattributed`.
   - Found in the entry named by `hostMeter.platformBlueprint` (default `platform`): `_platform`
     (the child's synced platform components).
   - Found in one blueprint whose entry says `metering: adapter`: **skipped**, its provider-side
     adapter is the bill and the meter must not bill it twice (`skipped_containers_total`).
   - Found in one `host` blueprint: that blueprint.

A pod mixing two blueprints' images is split, container by container. `_platform` is metered like
any bucket; its price (0 by default) is the price list's concern, not the meter's.

## Sandbox run namespaces

A blueprint's sandbox test runs in a namespace `bp-sbx-<runId>` that the platform creates and stamps
(and that nobody else can create or change): the label `krateo.io/sandbox-run-id` marks it, the label
`krateo.io/sandbox-blueprint` names the blueprint, the annotation `krateo.io/tenant-username` names the
tenant its usage is reported under, and the annotation `krateo.io/chart-digest` carries
`sha256:<64 lowercase hex>`, the digest of the chart the run installs (immutable, set at creation).
The meter recognises a run by the label `krateo.io/sandbox-run-id`, never by the name prefix, and meters
every pod and PVC in it under the stamped tenant. A run namespace without a tenant annotation is not
metered. Tenant namespaces are untouched, and a namespace with `krateo.io/tenant-user` is always a
tenant namespace.

The whole namespace goes where its digest says, instead of the per-container image join (a run's pods
are not synced child pods):

- `krateo.io/chart-digest` equals the blueprint record's `approved.digest`
  (`krateo-blueprint-records/blueprint-record-<blueprint>`): the namespace's usage is attributed to
  the blueprint (`compute.cpu`, `compute.memory`, `storage.pvc`, `blueprint.active`). An `adapter`
  `approved.metering` skips it, like any adapter-metered blueprint.
- Anything else is refused and billed as `_unattributed`, never dropped and never given the blueprint
  fee metric. The reasons, counted in `host_meter_sandbox_refused_total{reason}` and logged once per
  namespace and reason (not every tick):
  - `absent`: no `krateo.io/chart-digest` annotation;
  - `malformed`: not `sha256:` followed by exactly 64 lowercase hex digits;
  - `mismatch`: a well-formed digest that is not the record's `approved.digest`, including a record
    that has no approved digest, no record, or no blueprint label.

The record is read uncached on every sample, like the index and the rollout record, so an approval
that moves `approved.digest` is seen on the next tick. The existing
`host_meter_unattributed_containers_total{reason="sandbox_digest_<reason>"}` also counts the refused
container observations.

## Metrics, window, ids

Window `[floor(now/5m)*5m, +5m)` UTC, closed `grace` after it ends. One record per
`(tenant, namespace, blueprint, metric)` and window, `source=host-meter`.

| metric | unit | quantity |
|---|---|---|
| `compute.cpu` | core | max(requested, used). Requested: sum of container CPU requests x seconds running in the window / window. Used: CPU seconds consumed inside the window / window seconds, an average core level, from deltas of the kubelet's cumulative `usageCoreNanoSeconds` counter |
| `compute.memory` | GiB | max(requested, used); used is the mean of the sampled working set |
| `storage.pvc` | GiB | mean bound capacity; the blueprint of the pods mounting the claim, `_unattributed` if none |
| `blueprint.active` | instance | 1 per (tenant, blueprint) and window with at least one matched running container of the blueprint (real blueprints only, never `_unattributed` or `_platform`). A level held over the window, like every metric; the hourly fee is converted in the price list |

**CPU counter.** Each tick reads every node's kubelet directly,
`https://<node InternalIP>:10250/stats/summary`, with the meter's ServiceAccount token. The kubelet
authorizes `/stats/*` as `nodes/stats get`, so that is the whole grant (plus `nodes get, list`).
**`nodes/proxy` is deliberately not granted**: a GET on it reaches the kubelet's full API, including
exec over a WebSocket upgrade, which is node-level code execution. The kubelet's serving certificate
is verified against the cluster CA (the pod's `ca.crt`); there is no insecure mode. A cluster whose
kubelets serve a self-signed certificate (kubeadm's default, and kind's) must enable
`serverTLSBootstrap` so the kubelet's certificate is issued by the cluster CA; GKE kubelets already
are. If the certificate does not verify, the meter reads no CPU for that node (counted, logged) and
bills requests only. Where NetworkPolicies are enforced, allow the meter's egress to node IPs on
10250 (the chart ships no NetworkPolicy). Then it adds, per container, the counter's delta since the previous reading to the
windows that interval covers (split in proportion to time). A container first seen mid-life is
baselined at its counter value; one whose `startTime` is inside a still-open window counts from 0
(so a meter restart recovers what it can); a new start time or a counter that went down is a new
instance, counted from 0. A missed tick loses nothing, because the next delta covers the gap.
Memory and PVC capacity are sampled gauges averaged over the window's ticks.

Requests of a pod deleted before its window closes are billed up to the last time it was seen
(the meter keeps a snapshot per pod). `resourceId` is `<namespace>/<blueprint>` (storage:
`<namespace>/<blueprint>/<storage class>`). `recordId` is showback's `deterministicID`, the
function the collector already uses (`showback.RecordID`), so re-sending a window is a no-op.
Tags carry `index_version` (the index content the attribution used), `namespace`, and `basis`
(`requests` or `usage`, which side of the maximum won).

Failure rules: an unreadable host writes nothing for the window (retried for `maxLate`, then a
counted gap); a kubelet stats outage bills on requests only for that tick, and loses no CPU (the counter's next delta covers the gap); an index that does not decode
fails the sample rather than attributing from a partial index. No window is backfilled when the
meter starts, and a closed window is never re-attributed.

## The image index

One ConfigMap per blueprint, in the namespace that holds the blueprint records:

```yaml
apiVersion: v1
kind: ConfigMap
metadata:
  namespace: krateo-blueprint-records
  name: blueprint-images-<blueprint>
  labels:
    krateo.io/blueprint-images: "true"
    krateo.io/blueprint: <blueprint>
data:
  metering: host                       # host | adapter (absent = host)
  sha256-<64 hex of the chart digest>: sha256:<image digest>,sha256:<image digest>   # sorted, comma-separated, no spaces
```

- The key is the approved chart digest with `:` replaced by `-` (a colon is not a valid key
  character); the only other key is `metering`; no binaryData. Each chart key holds the image digests of that chart; older approved versions keep their
  key because tenants keep running them.
- **Append-only.** A key is never removed and its digests are never removed; the writer verifies
  this before every write. An entry is refused above 900 KiB.
- An entry exists only for a blueprint that has a record (except the platform entry, see below)
  `krateo-blueprint-records/blueprint-record-<name>`, and only under that record's
  `approved.digest`.
- `metering` is the record's `approved.metering` (`adapter` | `host`; absent is `host`), copied
  verbatim. The writer never reads `chart.metering`, which can belong to a pending, unapproved
  submission. The guard requires the index's `metering` to equal the record's `approved.metering`.
  A value outside `adapter|host` writes nothing. There is no configuration list. The meter skips
  an entry whose mode is `adapter`.
- Who may write the ConfigMaps is enforced by an admission policy shipped separately; the writer's
  ServiceAccount is the one identity it admits.

## The index writer

`host-meter index-writer` (the same image and binary as the meter, its own Deployment and
ServiceAccount, `hostMeter.indexWriter.enabled`, off by default). It is a polling Deployment, not
a CronJob: sandbox run namespaces are deleted when the run ends, so a periodic job can miss the
pods whose imageIDs it exists to record; polling every 15 s keeps the window small and needs no
leader election, since each pass is a read-merge-write with the resourceVersion it read.

Sources, both admitted only for the record's `approved.digest`:

1. **`status.chartImages`** of a CompositionDefinition: `{chartDigest, renderedWith,
   images: [{ref, digest?}]}`. Admitted when `chartDigest` equals the approved digest and
   `renderedWith` is exactly `defaults` or `defaults+render-values` (the chart rendered with a
   render-only values file shipped inside the chart package, named by its `krateo.io/render-values`
   annotation, so the approved digest covers it). Any other value, or none, is skipped. An image with no digest (a bare tag) is not indexed: resolving a
   tag needs the registry, and a tag is mutable. The writer reads it through the
   `ChartImagesSource` interface (`internal/indexwriter`); the CompositionDefinition field is
   being added to core-provider, and the blueprint is the definition's `krateo.io/blueprint`
   label, else its name.
2. **Sandbox runs**: namespaces `bp-sbx-<runId>` labelled `krateo.io/sandbox-run-id` and annotated
   `krateo.io/blueprint`. The imageIDs the kubelet reported for their pods (init containers
   included) are the ground truth of what actually ran. The test digest lives in the blueprint
   rollout ConfigMap (`<name>.tested-digest`, written by the platform only): if it is present and
   differs from `approved.digest`, the observation is refused; if absent (the sandbox runs before its
   result is written) it is admitted. A sandbox namespace carries no chart digest of its own, so a run of
   a newer, unapproved chart while an older one is approved would be indexed under the approved digest:
   the namespace should carry the chart digest it ran (open point).

## The platform entry

The entry named by `hostMeter.platformBlueprint` (default `platform`) is what makes a tenant
container `_platform`. It has no blueprint record and no sandbox run, so the record-anchored sources
cannot produce it. `hostMeter.indexWriter.platform.enabled` adds a source for it:

- The writer gets one object, uncached, by exact group, version, resource, namespace and name
  (`hostMeter.indexWriter.platform.object.*`; version, namespace and name are required, with no
  default and no discovery), and reads the status field at `statusPath` (default
  `status.platformImages`): `{digests: ["sha256:<hex>", ...], pods: <int>, missingImageID: <int>}`.
  The field is projected onto the object by a RESTAction, from the images the platform's pods are
  actually running (overrides included), so nothing about the object is assumed beyond that path.
- A digest must match `^sha256:[a-f0-9]{64}$`. Anything else is dropped and counted
  (`index_writer_refused_total{reason="platform_invalid_digest"}`), never trusted.
- `missingImageID` is the number of containers whose pod reported no imageID. Above 0 the list is
  partial: the writer logs it and sets the gauge `index_writer_platform_missing_image_id`.
- Absence never wipes the entry. A missing object, a missing field, an empty or all-invalid list
  leave the previous `blueprint-images-<platformBlueprint>` exactly as it is; each is logged (once
  per change) and counted in `index_writer_platform_reads_total{result}` (`ok`, `stale`,
  `object_missing`, `field_absent`, `empty`, `error`). A failed read is an error of the pass and writes nothing. (The
  previous CompositionDefinition source skipped these silently, with neither a log nor a metric.)
- Stale values. When a projection pass fails or yields nothing, the controller that projects the field
  leaves the old value in place, and lists the field in the object's `status.unrefreshedFields` (the
  last segment of `statusPath`, `platformImages` by default). The writer reads that list on every pass,
  defensively (absent, not a list or non-string items mean not stale). A listed field is stale: the
  previous entry is kept (the value is already indexed, so it is not written again), the read is
  counted `index_writer_platform_reads_total{result="stale"}`, the gauge `index_writer_platform_stale`
  is set to 1 and one log line is written per transition. The gauge is 0 on a fresh read. A source that
  is enabled but has no data (the field or the object is absent, for example a first-ever projection
  that failed, which leaves no `unrefreshedFields` to read) also sets the gauge to 1: it is the same
  operational problem, a platform set that is not being refreshed. While stale the writer logs a line carrying
  the fixed marker `cmp.index.platform_stale` at once and then once a minute, and the platform Alert
  `<release>-platform-stale` (`hostMeter.indexWriter.platform.alert`, default 30 lines in 1h, so stale
  for at least 30 minutes) counts it.
- The digests go under the key `sha256-<hex>` where the hex is the sha256 of the sorted,
  comma-joined digest set, in `blueprint-images-<platformBlueprint>` with `metering: host`. The
  source has no chart digest, so the set names its own key; an unchanged set writes nothing. Every
  index rule holds: read-merge-write with the resourceVersion, append-only, sorted comma-separated
  digests, the 900 KiB limit. Only digests the entry does not already hold under any key are added
  (the meter unions every key). Append-only means a digest the platform no longer runs stays
  indexed.
- While the source is on, the platform name belongs to it alone: a blueprint record, a sandbox run or a
  CompositionDefinition labelled with that name never write the entry
  (`index_writer_refused_total{reason="platform_name_reserved"}`), and the writer never requires a record.
  With the source off nothing changes.
- RBAC: the chart renders a Role in the object's namespace with `get` on that one resource name,
  from the same values. No wildcard.

The index guard (the admission policy that pins writes to the writer) is shipped separately and
must admit a platform key that is not a record's `approved.digest`.

### Digests the index does not know

`host_meter_unattributed_digests{tenant}` is the number of distinct container image digests the
meter saw in that tenant's synced pods in its last sample that no index entry holds (the
`not_indexed` case of `_unattributed`). A tenant that runs an older or newer platform version than
the index knows shows a non-zero value here instead of being silently mis-billed. It is a gauge
replaced every sample; a tenant with none has no series. (`host_meter_unattributed_containers_total{reason}`
counts container observations by reason, not distinct digests per tenant.)

### Platform footprint

A digest in the platform entry is metered `_platform`, billed at the price list's value for it (0 by
default). A digest proves bytes, not purpose: a tenant that runs a general-purpose image the platform
also runs gets that compute under `_platform`. `hostMeter.platformFootprint` makes an abnormal amount
of it visible. When a window closes, each tenant's `_platform` CPU and memory (the same
max(requested, used) the records carry, summed over its namespaces) is divided by the expected
`cpuCores` / `memoryGiB`:

- gauge `host_meter_platform_footprint_ratio{tenant,resource}` (`cpu` | `memory`), reset every window;
- above `factor`: counter `host_meter_platform_footprint_exceeded_total{resource}` and one log line per
  tenant, resource and window whose message carries `cmp.platform_footprint.exceeded`;
- an Alert (alert-provider, log alert) counts that line: `alert.threshold` lines per `alert.interval`.

It reads what the records computed and writes nothing back: the posted records are identical with the
check on or off (a unit test asserts it). Off by default; the expected size has no default.

## Tenant image claims

A tenant can run an image the approved chart does not ship (an overridden image digest). The
global index cannot know it, so it would be `_unattributed` (`not_indexed`). The index writer can
record it as a tenant-scoped claim instead (`hostMeter.indexWriter.tenantClaims.enabled`).

A child is just another composition of the parent, so the collector reads it like one and never
opens it: no child kubeconfig and no child credential is read, held or accepted.

Where the data comes from, two parent-side facts:

- **What the composition says it runs.** The tenant's object on the parent (`tenantClaims.projectionKind`,
  default `SelfserviceKrateo`, in the tenant's host namespace) carries a per-composition breakdown in
  `status.<imagesField>` (default `runningImagesByComposition`):
  `[{compositionId, group, kind, namespace, images: [<kubelet imageID>, ...]}]`, projected
  by the platform from the pods the vcluster syncer put on the host. Only the objects in the child's
  own host namespace are read.
- **What the host ran.** The synced pods in that same namespace keep the labels of the inner workload,
  including `krateo.io/composition-id`, and the syncer adds `vcluster.loft.sh/managed-by`. Their
  `imageID`s are the host kubelet's.

The projection is the claim and the pods are the proof. It is the projection that carries the Kind
(the only thing that turns a composition id into a blueprint through the parent's records); reading
the pods alone would give image digests grouped by id with no way to name the blueprint, and would
re-implement the grouping the projection already does. The tenant administers its child, so the
label and the projection are both claims; they decide nothing the host did not observe.

A claim is stored (ConfigMap `blueprint-tenant-images-<tenant>`, key `<blueprint>`, sorted
digests, append-only) only if all of these hold:

1. The blueprint is derived from the parent's approved records: the composition's Kind (the chart
   name from the record's `chart.url`, `_` read as `-`, each hyphen part title-cased: `web-app` is `WebApp`; the same rule the selfservice rollout uses) maps to an approved, host-metered
   record. A Kind that maps to none, or to two records, is refused. No label, annotation or name
   from the child is read.
2. The tenant holds that blueprint's grant in the rollout record.
3. The host kubelet ran the digest in the tenant's host namespace, in a pod carrying the syncer's
   managed-by label **and the same `krateo.io/composition-id` and `krateo.io/composition-kind` as the composition that claims it, and the same `krateo.io/composition-group` when the claim names a group**
   (init and regular containers of every pod count). A digest the host never saw, saw only in a pod
   without that id, saw only for another composition, or saw only in another tenant's namespace, is
   never stored (`claim_not_observed`). Pods are listed per tenant namespace and never pooled.
4. The global index holds nothing for the digest. A claim for a digest of the platform entry, of
   another blueprint, or of an adapter is dropped and counted
   (`index_writer_refused_total{reason="tenant_claim_shadowed"}`).
5. The field is not listed in the object's `status.unrefreshedFields` (`claim_stale`), and exists at
   all: a composition with no `images` is no information, and a stored claim is never removed.

An unreadable projection is counted as `index_writer_refused_total{reason="projection_unreadable"}`
and keeps the earlier claims; the gauge `composition_images_projection_last_read_timestamp_seconds{tenant}`
is the age of the last successful pass. RBAC: besides the existing cluster-wide `pods` and
`namespaces` `get, list`, the writer needs `list` on the projection resource (`selfservicekrateoes`); it reads no Secret and
no Service. Tenant namespace names are not known up front, so the grant is cluster-scoped on that one
kind unless the platform renders a per-namespace RoleBinding for the collector's ServiceAccount.

In the meter, `classify` consults the tenant's claims only when the global lookup returns nothing,
and then applies the same grant and mode checks as for any blueprint. One digest claimed for two
blueprints of one tenant is `shared` (`_unattributed`). The claim set's version is appended to the
`index_version` tag.

When it applies: the meter classifies every container on every tick (30 s by default) and keeps
the last verdict in the pod's snapshot; a window is computed from those snapshots when it closes
(window end plus grace). A claim that lands before a window closes therefore attributes the whole
of that window's request-based quantity and its `blueprint.active`; CPU measured from the kubelet
counter before the claim stays in the bucket it was measured in. A window that has been written is
never re-attributed.

Residual: a tenant that forges the Kind of another blueprint it holds moves its own containers
onto that blueprint (compute is priced identically for every blueprint; only the
`blueprint.active` fee differs). A tenant that suppresses its status stays `_unattributed`.

## Showback authorization

The meter posts with its own projected ServiceAccount token (audience `showback`, the collector's
mechanism). Showback's values must list the meter's ServiceAccount with the source it posts
(`hostMeter.source`, default `host-meter`); the default name derives from the release:

```yaml
# showback values
auth:
  writers:
    - user: system:serviceaccount:<release-namespace>:<release>-cmp-usage-collector-host-meter
      sources: [host-meter]
```

## What this does not prove

A digest proves which bytes ran, not what they did. A tenant can run a granted blueprint's image
with a different command, so the carrier blueprint's price applies to that work. The price list
removes the exposure by pricing `compute.cpu`, `compute.memory` and `storage.pvc` identically for
every blueprint and putting each blueprint's premium on `blueprint.active`. Attribution is
per blueprint, not per composition: composition identity on a host pod is written by the child.

## Run it

The chart values are in [configuration.md](configuration.md#host-meter); the kind proof is
`make e2e-host-meter` (`hack/kind/e2e-host-meter.sh`): host namespaces simulated with labels and
pods running known images, the real index writer building the index from a sandbox namespace, the
meter posting to a fake showback, the posted records asserted.
