---
type: Decision
title: cmp-usage-collector — child reader
description: How the child reader reads each tenant child through the read-only credential its composition publishes (status.childAccess), and turns what it reads into compute rows, resource ledger revisions, observed totals and heartbeats for showback; what it trusts, what it removes, and how to run and prove it.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [child-reader, showback, compute, ledger, heartbeat, meterdefinition]
timestamp: 2026-12-14T00:00:00Z
---

# Child reader

One loop in the parent collector reads every tenant child, and replaces the host meter's kubelet and
host-pod path. It needs nothing from the substrate that runs the child: only the contract below.

## The contract it consumes

- **Discovery.** The SelfserviceKrateo compositions of the parent (group `composition.krateo.io`,
  kind `childReader.composition.kind`). The served versions of the group are discovered, never pinned:
  the kind is listed at each version that serves it and the answers are merged by UID, preferring the
  version that carries `status.childAccess`.
- **Tenant.** The `krateo.io/tenant-user` label of the composition's **namespace**. Nothing read from a
  child decides a tenant. A composition in a namespace without that label has no tenant and is skipped.
- **Credential.** `status.childAccess = {version: v1, secretRef: {name, key}, identity, observedAt}`.
  The Secret is in the composition's namespace and holds a kubeconfig for the read-only identity
  (`showback-reader`: get/list/watch on pods, persistentvolumeclaims, namespaces, services,
  `composition.krateo.io/*`, `metrics.k8s.io` pods and nodes, and on every kind a MeterDefinition names;
  no Secrets, no ConfigMaps, no exec, no log, no write). The reader re-reads the Secret on every poll
  (a rotation needs no restart), reuses the client while the bytes are unchanged, and on a 401 re-reads
  once before it calls the child `unauthorized`. Nothing is written to disk or logged.
- **MeterDefinitions.** `showback.krateo.io/v1alpha1` `MeterDefinition`, cluster-scoped, read from the
  parent. An invalid definition is skipped and counted (`child_reader_meter_definitions_invalid`).
  The reader also publishes, on each definition's status subresource, `status.childrenWatched` (children
  that could list the kind in their last poll) and `status.objectsObserved` (objects of that kind listed
  across them). The write is a merge patch naming only those two fields (the `Ready` condition is
  showback's), sent only when a value changed and at most once a minute per definition, and not before
  every child has been polled once. A child whose last snapshot failed does not count as watching.

## What it does every poll (60 s per child, plus jitter, at most `concurrency` at once)

1. Paged `LIST` of pods, PVCs, the composition CRs (every kind served in `composition.krateo.io`) and
   every kind a MeterDefinition names; `metrics.k8s.io` PodMetrics when the child serves them (asked
   when the credential changes, then about every minute while the answer is no). A kind the child does not serve is zero objects.
2. **Compute rows** (source `host-meter`, per 5-minute window per composition). Per running pod the
   level is the sum of its regular containers' requests (init and ephemeral containers are ignored),
   and `max(requested, used)` under `useFigures: bill` when pod metrics are served; the row's `basis` tag is `max` when
   every contributing pod had metrics. Under `bill` it is `some` when only a part had them (in any sample of the window) and `none` when
   none had; under `off` and `report`, and on disk rows, it is `requests`. The window quantity is the time-weighted average
   over the whole window of what was sampled: a pod seen 4 of 5 minutes contributes 4/5. A span nobody
   sampled is never filled in, and a window with no sample after its end is dropped and counted
   (`child_reader_window_gaps_total`), never zero-filled.
   - `composition_id` is the pod's label `krateo.io/composition-id`; `blueprint` and `blueprint_version`
     come from the composition CR the id names (its Kind through the blueprint records, its CRD version);
   - pods in any of the child's platform namespaces (`childReader.platformNamespaces`, default
     `krateo-system`, `kyverno`, `kube-system`; the legacy single `childReader.platformNamespace`, when set, is
     added to the list) are the child composition itself (`composition_id` = the parent composition's UID,
     blueprint `selfservice-krateo`), whatever label they carry;
   - an unlabelled pod, or an id no composition has, is `_unattributed` (resource id `_unattributed`);
   - a composition whose Kind is in no blueprint record is `_unattributed` with the id kept and tag
     `registry=unknown`; a pod without a known composition but with a mapped `krateo.io/composition-kind`
     label takes that blueprint, version empty, `registry=unknown`;
   - the blueprint records are kept while an answer is empty or partial (a window is written only from a complete snapshot); a record that
     cannot be read at the first reading after a start is unknown, so its Kind has no application until it is readable;
   - compositions of a blueprint whose record says `approved.metering: adapter` are skipped here (their
     adapter is their bill) and left out of the observed totals too, so the totals stay equal to the rows.
   - PVCs (`storage.pvc`, one row per storage class) follow their `krateo.io/composition-id` label, else
     the pod that mounts them.
3. **External resources**, from the MeterDefinitions, as `ResourceRevision` rows posted to
   `POST /v1/resources` and diffed against showback's open rows (`GET /v1/resources?tenant=&open=true`):
   the reader keeps no state. A new object opens a row with `started_at` = its creationTimestamp and
   `revision_start` = `max(creationTimestamp, window floor of now)`; a changed `(quantity, unit,
   attributes, blueprint, tags)` opens a new revision starting now; an object with a `deletionTimestamp` ends
   its row at that timestamp; an open row the snapshot no longer lists ends at the first poll that
   missed it with `ended_estimated: true`. A listed object that already carries a deletionTimestamp never
   opens a row. The compositions themselves are rows of type `composition` (the child's, and the parent
   composition that stands for the child).
4. **Observed totals** (`POST /v1/observed`): compute = the totals over **every** Running pod and every
   bound PVC the child listed, adapter-metered workloads left out, folded from the same per-pod and per-PVC
   observation, over the same span, as the rows: a pod that starts between two polls counts from its start
   on both sides, a pod in no composition is in the total and in no attributed row (so the unattributed
   check keeps reporting it), and a pod that is not Running is in neither. A Job pod of any namespace is
   treated like every other pod. External = the count of **all** objects of each kind a MeterDefinition
   names, before its `where` and blueprint filters, per metric, per window.
5. **Heartbeats** (`POST /v1/heartbeat`, feeds `compute` and `external`): `ok` only after a complete
   snapshot (and, for `external`, after the ledger diff and the observed counts were posted). Otherwise the
   status says why: `unreachable` (network, timeout, 5xx, incomplete discovery), `unauthorized` (401),
   `forbidden_kind` (403 on any list; the detail names the kind), `no_credential` (no childAccess, no
   Secret, no key, unparseable kubeconfig). A child that is new is announced `never_observed` before its
   first snapshot. A failed snapshot posts no rows at all: a failure reads as stale, never as zero.

**Roster** (`POST /v1/roster`): after every successful, complete listing of the children the reader posts the
set of live tenants. Showback expects only those tenants to report, so the feeds of a tenant whose child is
deleted stop being flagged stale (its usage history stays). A failed or partial listing (a served version that
cannot be discovered or listed, or the composition kind served by no version at all, as during a CRD roll) posts no
roster and keeps the known children, so neither an API error nor a roll retires a live tenant. An empty roster is
posted only when the kind is served and every served version listed with zero items. It needs a showback
that serves `/v1/roster`.

When a child's composition disappears from the parent, its open ledger rows are ended (estimated). A
parent read that fails keeps every known child. A reader that was down while a child was removed does
not know it: end such rows with showback's admin tools.

## When a figure or a reading is missing

Figures of use are read only as `childReader.useFigures` says: `off` (default) asks no child for them and bills requests; `report`
reads and shows them and bills requests; `bill` bills the larger of request and use per running program. In `bill` a container is counted as
using at most its limit, and one without a limit at most `childReader.useCeiling`; the request stays the floor. What is cut is
logged per tenant and shown in `child_reader_use_cut`.

A child that serves no pod metrics is asked again about every minute. `child_reader_use_figures_children{visible="all"|"some"|"none"}`
counts the children by how many of their running programs had a use figure; a program without one is counted on its requests.

A child that refuses the reader (`forbidden_kind`, `unauthorized`: a right was removed, or the credential is not accepted) is not
read, and nothing is recorded for that time. Each refused snapshot logs `cmp.usage.read_refused`; the chart's Alert counts the line.
The Alert reports the gap, it does not fill it.

## The platform's own programs (`childReader.platformPrograms.selectors`, empty by default)

What runs on this cluster to provide a child's platform is not inside the child. With selectors set, the reader also reads, in the
namespace of the child's composition, the pods a selector matches, the claims a selector matches and the claims those pods mount, and
counts them on the child's platform line (their use figures as `useFigures` says). Nothing else of the namespace is read, nothing of
them is stored or logged. Under `secretAccess: kyverno` the right is one fixed ClusterRole (`get`, `list` on pods and volume claims; pod
metrics unless `useFigures` is `off`), bound by a RoleBinding in every namespace labelled `krateo.io/tenant=true`, also one that holds no
composition yet; a generated binding follows the label. Kyverno reads Namespaces and is given `bind` on that one ClusterRole, no right on
pods or claims of its own. The right cannot be limited by label. Whatever matches is counted, also a copy
of one of the child's own programs if the cluster shows one there: choose selectors such a copy cannot match. `{compositionName}` in a selector stands for the
name of the composition, and `{spec.<path>}` for that string field of its spec; a child for which they match nothing is reported. What the selectors of two compositions of one namespace both match is counted for neither and reported. This protection is covered by a unit test; it has not been shown on a cluster. A read that fails leaves
the platform's programs out of that snapshot, counts `child_reader_refresh_failures_total{what="platform_programs"}` and logs
`cmp.usage.platform_programs_missing`, which the Alert counts.

## Requests the parent adds (`childReader.requestDefaults.enabled`, off by default)

The compute figure of a window is, for every running pod the child lists, what its regular containers request; under `useFigures: bill`, where the child serves pod metrics (`metrics.k8s.io`; a vcluster serves none unless that is switched on), the larger of the request and what the metrics report. Compute is therefore billed at least on what the running containers request, and storage on the size of the bound volume claims. On a parent that gives each customer namespace a LimitRange (`defaultRequest`, for example 0.05 core and 64 MiB per container), the parent adds that request to ITS copy of a pod whose container states none. The child's own copy states nothing, so such a container counts as 0 and the figure is lower than the room the parent keeps free.

With the switch on:
- the reader reads, per child, the LimitRanges of the namespace its composition lives in on the parent (the namespace of the composition object it already reads), every refresh (default 1 minute). A namespace without a LimitRange is an answer: nothing to add. Needs `get` and `list` on `limitranges` (cluster-wide, read-only), added to the reader's ClusterRole only with the switch on.
- a container of a regular container list that has no entry in `resources.requests` for a resource gets the default for that resource; a request written as 0 is a stated request and stays 0; a container with a limit and no request has the limit as its request. Where several LimitRanges set the same resource, the lowest value is taken (the apiserver applies one of them, not always the same one, so the lowest is what was reserved whichever applied). **With more than one LimitRange setting the same resource in a namespace the figure can be lower than what the parent reserved; with one LimitRange per namespace it is exact.** Measured against a real apiserver: with one LimitRange per namespace the figure equalled what the server applied for every pod; with several (35 pods) it was never above it and was below it for 6 of them, by 25 to 50 percent of that pod's CPU and not at all for memory. A namespace like that is counted in `child_reader_request_defaults_children{state="several"}` (also in `applied`) and logged once, then once an hour. **Init and ephemeral containers stay out, as they always were**, whatever the parent adds to them.
- a row that has at least one such container carries the tag `krateo.io/request-defaults=limitrange` (next to `basis`), so the amounts that moved can be found in the store. The tag is one of the platform's own: switch the option on only with a showback release that knows it as such (an older showback lists it as a tag of the customer).
- a change of a LimitRange acts from the next window on (never inside the window being accumulated). A child whose namespace has not been read once is not sampled until it has been (so that no window starts from a lower figure by accident).
- a read that is refused or fails keeps the last known defaults, or none if there were none, counts `child_reader_refresh_failures_total{what="limitranges"}`, shows the child in `child_reader_request_defaults_children{state="unreadable"}` and is logged at first and then once an hour: the figure is then the one without defaults, and says so.
- limits: a pod created before the LimitRange existed (or before its values changed) got the old default on the parent while the reader applies today's; a `min`, a `max` or a ratio in a LimitRange never raises a request and is not read; a request set on the parent by a mutating policy is not seen.
- with the switch off nothing is read, no right is added and every figure, row and tag is what it was.

The rule is Kubernetes' own, checked against a real apiserver: `internal/childreader/kindcheck_test.go` (build tag `kindcheck`, `KUBECONFIG` of a kind cluster) creates LimitRanges (one, default-limit only, request and limit, cpu only, max only, pod-type, none, two in both creation orders with the larger value on either name, two with disjoint resources) and pods (bare, cpu only, memory only, both, zero, limit only, two containers), and compares the requests the apiserver stored with what `DefaultsFromLimitRanges` and `effectiveRequests` compute.

## Tags of an order (`childReader.orderTags.enabled`, off by default)

An order is a composition inside a customer's platform. With the switch on, its labels become tags on what it costs, for the keys of one
list: the ConfigMap of this cluster that `collection.resourceRecords.publishedTagKeys` names. The reader gets `get` on that one ConfigMap.

- **Which labels.** The label's key is on the list and is a tag key (letters, digits, `.`, `-`, `_`, at most 63), its value is not empty and has at most 63 bytes. A key the platform writes itself (`composition_id`, `basis`, `class` and the others) is never taken from a label. Every other label stays where it is.
- **At most 16 per order.** With more, the first ones in the order of the list are sent, so which are sent does not change from one reading to the next. Put the keys that matter first. It is one limit for compute and for external resources, so that a tag covers all of an order's costs or none of them.
- **Compute and storage** (the 5-minute records): a window has the tags the order had when the window was first read. A tag that is added, changed or removed acts from the next window on. If the sampling changes hands inside a window, each part has its own.
- **External resources and the order's own entry** (the ledger): a change of tags is a new revision, also when nothing else changed. showback rates the ledger by the hour, and **the whole hour gets the last tags of that hour**; a fee for the creation of an order has the first ones.
- **The list** is read again at every refresh. One that does not exist, or that lacks the named key, holds no tag key: compute has no tags from the next window on, and every open ledger entry loses its tags with one revision; they come back with another one when the list is back. The log says so at first and then once an hour ("the list of tag keys holds no key"), and `child_reader_order_tag_keys` is 0. One that cannot be read leaves the known keys in use; after a start without any, compute is recorded without tags, and ledger entries keep the tags they have. It is counted (`child_reader_refresh_failures_total{what="tag_keys"}`) and logged at first and then once an hour.
- **showback.** Tags on ledger entries need showback 0.17.0 or later (`resourceTags` in `GET /v1/capabilities`, asked at every refresh). An older one gets its entries without tags, as before; `child_reader_order_tags_on_ledger` is then 0 and the log says so. Compute records carry tags with any showback this chart supports. Costs without a tag are reported from showback 0.16.0 on.
- **No amount changes.** Record ids, quantities and the number of usage records are the same with the switch off and on. The ledger gets one revision per entry when its tags first appear, and one per change.
- **Left out.** Labels whose key is on the list but that are not sent are counted by reason in `child_reader_order_tags_left_out_total` and logged per tenant as a number, never with key or value.
- **A tag never costs an entry.** If showback refuses ledger entries (400) because of a tag, for example a key that a later release reserves, the entries of the orders with those tags are sent once more without tags, and everybody else's as they are. It is counted (reason `refused`) and logged at first and then once an hour. The same tags are tried again when showback's `GET /v1/capabilities` answers differently, or after a restart of the reader; other tags of the order are tried at once. An upgrade of showback that leaves that answer as it was is not noticed: restart the reader then. This covers ledger entries only: showback does not check the tags of usage records (true up to 0.18.1). If a later release refused a usage record because of a tag, its window would be lost; the reader must then send it again without the tags of orders, too.
- **Before a rollback to 0.15.0 or earlier:** switch it off and wait for the next reading (`childReader.poll`): the open entries then get a revision without tags. An earlier release does not know tags on entries. If you roll back at once, an entry that ends afterwards is written without the tags it had, also for its last hours.

Not covered, because it belongs to no order the reader sees:

- the costs of the AI gateway and manual charges: they come to showback another way;
- usage that belongs to no order (`_unattributed`);
- the base costs of a customer's platform itself: its own programs, its disks and its own entry;
- **an order placed on this cluster, outside a customer's platform.** Here the reader lists one kind only, the customer platforms (`childReader.composition.kind`), and reads orders inside them. An order on this cluster gets no record from it at all, with or without tags.

## MeterDefinition semantics

| Field | Behaviour |
|---|---|
| `match.resource` | `(group, kind)`; `""` is the core group. |
| `match.blueprints` | Empty = any. Else the object's composition's blueprint must be listed (an object with no composition never matches a non-empty list). |
| `match.where` | Dotted path equals string (numbers and booleans compare by their plain rendering). A missing path does not match. |
| `class.from` | Ordered. The first path that yields a value wins; with a `map`, the mapped value (a value the map does not name falls through to the next source); else `class.default`. No `class` stanza: class `""`. |
| `quantity` | `{value}` constant, or `{path, factor, offset, mutate}`: `value*factor + offset`, then `mutate` (`none`, `ceil`, `floor`, `numbool`). Numbers, numeric strings, Kubernetes quantities (`10Gi`, `250m`) and booleans are read. Unreadable, negative or non-finite: the object is observed but has no row (`child_reader_extract_failures_total`). |
| `attributes` | Name -> dotted path, carried on the row. `name`, `namespace`, `kind` and `class` are always set and cannot be overridden. |

Paths are dotted field paths only: no JSONPath, no CEL, no list indices.

## What was removed, and what stays

Removed: the kubelet `/stats/summary` sampler and `nodes/stats` RBAC; the host pod listing of tenant
namespaces; every use of a substrate's labels; the platform digest set, its writer (`index-writer`), the
footprint check and the per-blueprint image attribution (the image index and the tenant claims); the
`blueprint.active` metric. A CI job fails if the string `vcluster.loft.sh` appears in the reader, the
sandbox meter, the showback client, the blueprint records or the chart; the only files allowed to carry it
are the OpenStack adapter's own child discovery (`.github/vcluster-label-allowlist.txt`).

Kept: the OpenStack adapter and its health loop; the sandbox meter ([host-meter.md](host-meter.md)); the
blueprint records (approved digest and metering mode, and the Kind -> blueprint mapping derived from
`chart.url`).

## Run it

```bash
helm install cmp-usage-collector ... --set childReader.enabled=true --set showback.url=...
```

showback must list the reader's ServiceAccount (`<fullname>-child-reader`) as a writer for the sources
`host-meter` (compute rows) and `ledger-reader` (resources, observed, heartbeat). Grants: see
`helm/cmp-usage-collector/templates/child-reader.yaml` (cluster-wide list/watch of the composition kind and
of MeterDefinitions, patch on `meterdefinitions/status`, no Secret) and `child-reader-secret-grant.yaml` (a Kyverno GeneratingPolicy that generates, per
tenant namespace, a Role with `get` on exactly the Secret that composition names, and its RoleBinding).
With `childReader.networkPolicy.enabled`, egress is limited to DNS, the parent API server
(`kubeAPI.to`), showback (`showback.to`) and the child API servers (`childAPI.to`, required).

Proofs: `go test ./...` (fake child API, fake showback, client-go fakes); `helm unittest`; and
`hack/kind/e2e-child-reader.sh` (one plain kind cluster as parent and child, a fake showback; run it
through `~/krateo/heavy.sh`).

## What this does not prove

Everything read from a child is a claim of the tenant who administers it: a forged composition id only
moves cost between that tenant's compositions, and nothing a child says changes a tenant. The observed
totals catch label loss and pods that fall in no composition (the unattributed check), not a child that hides pods from the reader.
Where pod metrics are served, the same pod-level `max(requested, used)` of 60 s samples misses sub-minute bursts the kubelet counter used
to cover (accepted loss). The served version of a composition kind in the child decides `blueprint_version`
when several are served (the first the server lists): unverified against core-provider's version policy.
