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
   every kind a MeterDefinition names; `metrics.k8s.io` PodMetrics when the child serves them (probed
   when the credential changes). A kind the child does not serve is zero objects.
2. **Compute rows** (source `host-meter`, per 5-minute window per composition). Per running pod the
   level is the sum of its regular containers' requests (init and ephemeral containers are ignored),
   and `max(requested, used)` when pod metrics are served; the row's `basis` tag is `max` only when
   every contributing pod had metrics, else `requests`. The window quantity is the time-weighted average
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
   - compositions of a blueprint whose record says `approved.metering: adapter` are skipped here (their
     adapter is their bill) and left out of the observed totals too, so the totals stay equal to the rows.
   - PVCs (`storage.pvc`, one row per storage class) follow their `krateo.io/composition-id` label, else
     the pod that mounts them.
3. **External resources**, from the MeterDefinitions, as `ResourceRevision` rows posted to
   `POST /v1/resources` and diffed against showback's open rows (`GET /v1/resources?tenant=&open=true`):
   the reader keeps no state. A new object opens a row with `started_at` = its creationTimestamp and
   `revision_start` = `max(creationTimestamp, window floor of now)`; a changed `(quantity, unit,
   attributes, blueprint)` opens a new revision starting now; an object with a `deletionTimestamp` ends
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

## Tags: the labels of a composition on its usage rows

`childReader.tagKeys` (flag `--tag-keys`, `CMP_USAGE_COLLECTOR_CHILD_READER_TAG_KEYS`) is a list of label keys. For every compute usage record
of a composition, the value of each listed label **of the composition object** (never of a pod, PVC or any other object, which a tenant can
label as it likes) becomes a tag of the record, so showback's per-tag rollups can aggregate and filter by it. There is no default list: the
deployment names its own keys (a platform would list the keys its tag policy governs).

- A key the composition lacks, or holds empty, is **left out** of the record: nothing is invented, no placeholder is sent, and no other
  label is ever copied. The platform namespaces of a child take the labels of the parent composition that stands for the child. Rows of no
  composition (`_unattributed`) carry no configured tag.
- **Limits.** At most 16 keys; each a valid label key, not one of the tags set by the collector or showback (`basis`, `composition_id`,
  `blueprint_version`, `registry`, `storage_class`, `class`, `sandbox_run_id`, `charge`, `charge_type`), listed once; a bad list stops the
  process at start. A value is taken only when it is valid UTF-8, at most 63 bytes and has no control character; otherwise it is left out
  as if the label were absent and `child_reader_tag_values_dropped_total{reason}` counts it (once per composition per poll).
- **When a label changes.** A window is posted once, when it closes, with the labels the last poll at or before the window's end read: a change
  applies from the window in which it was read, **earlier windows keep the value they were posted with** (they are never re-posted for a
  tag), and a change made after a window ended does not reach it even if the window is closed by a later poll. A window kept for a retry is
  posted with the tags it was closed with. A removed label leaves the key out of the following windows.
- **Idempotency.** Tags are not part of the record id, so the ids, the quantities and the number of rows are exactly what they are
  without tags. If the same period is ever sent again with other tags (a restart that re-sends a window), showback replaces the row of that
  id with the later one (it collapses records by id), so nothing is counted twice and the latest tags win. A test holds that with and without
  tags the rows have the same ids and quantities, and that for a key the rows with each value plus the rows without it add up to the total.
- **External resources and compositions** (`childReader.tagResources`, off by default, needs `tagKeys`): the same tags, of the
  composition a resource belongs to, are also sent on the ledger revisions (`tags`, only the configured keys, absent when there are none),
  because showback derives the usage rows of external resources and compositions from the ledger itself. A tag change alone is one new
  revision of the resources of that composition (same quantity and attributes, `revision_start` now), nothing else is touched; an unchanged
  tag set posts nothing. It needs a showback that announces `resourceTags` in `GET /v1/capabilities` (it stores and returns the tags and
  derives the rows with them): the reader waits, not ready, until it does, because a showback that does not return the tags would make
  every tagged row look changed at every poll. The compute rows above do not need it.
- **What this does not cover.** The one-minute samples carry no tag. AI usage is written by other components, not by this reader: it
  carries none of these tags, so it lands in the "untagged" remainder of a key and the totals stay right.
- **Showback side.** showback's per-tag rollup puts a row in the "untagged" bucket only when its whole tags map is empty, and the collector's
  rows always carry `basis` and `composition_id`. A row without the chosen key therefore appears under no value of that key and not under
  "untagged" (see the changelog): showback has to report that remainder for the sums of a key to reach the total.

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
The same pod-level `max(requested, used)` of 60 s samples misses sub-minute bursts the kubelet counter used
to cover (accepted loss). The served version of a composition kind in the child decides `blueprint_version`
when several are served (the first the server lists): unverified against core-provider's version policy.
