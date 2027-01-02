---
type: Decision
title: cmp-usage-collector — design
description: How the parent finds each tenant child and its tenant, reaches the child's OpenStack and with which credential, why re-collecting a window cannot double count, how every failure is reported instead of written as zero, and how the service contract's health rows reproduce the OpenStack blueprint's emitter. With evidence and the decisions still open.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [design, showback, openstack, vcluster, tenancy, rbac, health]
timestamp: 2026-11-01T00:00:00Z
---

# Design

**Decision (taken): the parent collects.** Every tenant gets a child Krateo (a vcluster,
provisioned in the parent by the `SelfserviceKrateo` composition) and installs OpenStack there.
This collector runs in the parent, reads each child's OpenStack usage, and writes it to showback
stamped with the tenant **the parent** knows; it also writes the contract's health rows
([Health](#health)). The tenant cannot reach the reporting path, and the
OpenStack blueprint's own contract emitter stays off in the children.

Evidence is cited as `repo path:line` at these commits: the CMP assembly repository `116dfd5`,
krateo-selfservice-blueprint `f401e96` (0.2.51), krateo-openstack-blueprint `0.3.21`
(`dea1d0e`, the version the CMP catalog pins:
`assembly/service-catalog/openstack/SOURCE` in the assembly repository), showback `5da1a85` (0.1.3), loft-sh/vcluster
`v0.36.0`. "kind" means observed on the kind proof (`hack/kind/e2e-kind.sh`) with the real
vcluster 0.36.0 chart.

## (a) Finding each child and its tenant

| Fact | Evidence |
|---|---|
| A tenant namespace is labelled `krateo.io/tenant: "true"` and `krateo.io/tenant-user: <user>`; one onboarding shape names it `<user>`, another `tenant-<user>`. | assembly repository `assembly/parent-isolation/kyverno/01-tenant-namespace-on-login.yaml:82-88`; `assembly/showback/tenant-view/03-showback-tenant-restaction.yaml:10-13` |
| The tenant cost view shows a record when its `tenant` equals that label. So `tenant` must be the label value, nothing else. | `03-showback-tenant-restaction.yaml:15-17,61-65`; `assembly/showback/README.md:55-59` |
| Tenants cannot change namespace labels; their Role in the namespace covers only `selfservicekrateoes`. | `01-tenant-namespace-on-login.yaml:90-130`; `03-…:13` |
| The `SelfserviceKrateo` CR renders a `Vcluster` CR **in its own namespace** (`.Release.Namespace`), named `clusterName` (= `instanceName`), with the vcluster Helm release pinned to the same name. | krateo-selfservice-blueprint `chart/templates/vcluster.yaml:462-476`, `chart/templates/_helpers.tpl:31-34` |
| That namespace is the child's **host** namespace: the vcluster control plane and every synced child pod run there; one child per namespace. | `chart/templates/networkpolicy.yaml:1-5`; `docs/overview.md:27-31` |
| vcluster syncs each child Service onto the host as `<name>-x-<namespace>-x-<vcluster>` (hashed past 63 characters), labelled `vcluster.loft.sh/managed-by=<vcluster>` and annotated `vcluster.loft.sh/object-name` / `object-namespace` with the child object's name and namespace. The syncer writes those annotations itself, it does not copy them from the child object. | vcluster `pkg/util/translate/single_namespace.go:59-63`, `translate.go:117-152` (`HostAnnotations` excludes them from the copy, `addHostAnnotations` sets them), `types.go:10-22`; kind: `kube-dns-x-kube-system-x-alice` carries `managed-by: alice`, `object-name: kube-dns`, `object-namespace: kube-system` |

**So, from the parent alone** (`internal/discovery`):

1. list Namespaces labelled `krateo.io/tenant=true`; the tenant is `krateo.io/tenant-user`
   (a namespace without it is skipped and counted, never guessed);
2. in each, the Services labelled `vcluster.loft.sh/managed-by` group into children, one per
   label value (the vcluster name);
3. a child Service named `keystone-api` (OpenStack-Helm's keystone) marks an OpenStack
   installation; its `object-namespace` annotation is the child namespace it runs in. A child
   with no such Service has nothing to measure (not a failure). Several installations in one
   child are collected separately.

Discovery does not read the `SelfserviceKrateo` or `Vcluster` CRs: their API versions change with
every blueprint release (`composition.krateo.io/v0-2-51`, `v0-36-0`), while the host-side
objects vcluster creates do not.

**Nothing read from inside the child ever names the tenant.** Keystone project names and tags
are kept only as tags (`cmp.krateo.io/openstack-project`); a project named like another tenant
stays the child's tenant's (unit test `TestCollectStampsParentTenant`, kind step 5).

## (b) Reaching the child's OpenStack, and with which credential

**Decision (taken, this version): the collector bootstraps a read-only Keystone user per
installation and collects only with it.** The installation's admin openrc is read only to create
that user, and again only when the user's stored credential is missing, refused, or due for
rotation. **The credential is stored in the parent** (decided 2026-11-16; "Where the reader
credential lives" below), so a routine collection never opens the child at all.

### Reaching the child

The collector reaches each child's API server with the kubeconfig vcluster writes into the host
namespace, Secret `vc-<vcluster>`. Its keys are `config`, `certificate-authority`,
`client-certificate`, `client-key` and `token`; its server is `https://localhost:8443` and its
user `kubernetes-super-admin` (kind). The collector dials the vcluster Service
`https://<vcluster>.<namespace>.svc.cluster.local:443` with TLS server name
`<vcluster>.<namespace>`: the API server certificate carries `<vcluster>` and
`<vcluster>.<namespace>`, not the `.svc` forms (kind, SANs read with `openssl s_client`).

The child is opened only to bootstrap or rotate. Through it the collector touches exactly one
Secret in the installation's child namespace, and writes nothing there:

| Secret | Read | Written |
|---|---|---|
| `keystone-keystone-admin`: OpenStack-Helm's admin openrc, the OpenStack chart's default and the one its emitter reads (`blueprints/openstack/chart/values.yaml:386-390`, `templates/contract-emitter.yaml:78-81`) | only to bootstrap or rotate the reader | never |

It is read in memory and dropped. Nothing is cached, written to disk or logged; kind step 9 greps
the logs.

### Where the reader credential lives

**Decided (2026-11-16): in the parent.** One Secret per installation in
`reader.store.namespace` (default `cmp-usage-readers`), a parent namespace that holds nothing else
and that no tenant can reach:

| Secret | Read | Written |
|---|---|---|
| `cuc-reader-<20 hex>`: the name is a SHA-256 of (host namespace, vcluster, installation namespace); annotations `cmp.krateo.io/host-namespace`, `cmp.krateo.io/vcluster`, `cmp.krateo.io/install-namespace` name the installation, plus `cmp.krateo.io/rotated-at`, `cmp.krateo.io/keystone-user-id`; labels `app.kubernetes.io/managed-by: cmp-usage-collector`, `app.kubernetes.io/component: reader-credential`; keys `OS_AUTH_URL`, `OS_USERNAME`, `OS_PASSWORD`, `OS_USER_DOMAIN_ID` | every collection and every health evaluation | on bootstrap and rotation |

A Secret at that name whose annotations name another installation is treated as missing, so a
hash collision costs a bootstrap, never a foreign credential (`internal/store`, unit test
`TestForeignSecretAtTheNameIsMissing`). The admin openrc is never stored anywhere.

**Why a dedicated namespace, and not the tenant's host namespace.** Writing the credential needs
`create` on Secrets, and Kubernetes RBAC cannot limit `create` by name (the name is in the
request body, not the URL). In a dedicated namespace that holds only these Secrets, `get, create,
update` there is exactly the privilege needed and nothing more. In tenant host namespaces the same
grant would be `create` on Secrets in every tenant namespace, next to each vcluster syncer and its
synced Secrets, and the release namespace (`krateo-system`) is refused outright by the chart
(`fail` in `templates/rbac.yaml`), because there it would cover every platform Secret.

**What it buys.** The routine path (every collection, every health evaluation) reads only the
parent store and Keystone: the child kubeconfig, which is the child's `kubernetes-super-admin`,
is read only at bootstrap and rotation, once to look up the blueprint instance after an upgrade, and
to write an Event when a condition changes (`cmp_usage_collector_kubeconfig_reads_total{cause}`, zero
in steady state; unit test `TestRoutineCollectionNeverReadsTheKubeconfig`). A store that cannot
be read is a failed collection (`reader_store_failed`), never a reason to open the child or read
the admin credential (`TestStoreOutageNeverReadsKubeconfigOrAdmin`).

**Upgrade from a version that stored the reader in the child:** the parent has no credential yet,
so each installation bootstraps once (cause `missing`). The old `krateo-usage-reader` Secret in
the child is no longer read or written; its Keystone password is reset by that bootstrap, so it
holds a dead password and can be deleted by the child's administrator.

### The reader credential

On a collection the collector:

1. reads its stored credential from the parent. If it is there, not due for rotation, and Keystone accepts it
   (an unscoped token), the collector uses it. **Credential mode `reader`**: the admin openrc is
   not read.
2. Otherwise it bootstraps. This happens when the Secret is missing (cause `missing`), Keystone
   answers **401** (`invalid`: wrong, changed or disabled), or the Secret is older than
   `reader.rotationPeriod` (`rotation`, default 24h). Bootstrapping means:
   - read the admin openrc and authenticate as admin (project-scoped, the way OpenStack-Helm's
     own ks-user jobs use it);
   - find the `reader` role;
   - create `krateo-usage-reader` in domain `default`, or, if it exists, reset its password and
     re-enable it (a password change revokes its old tokens);
   - grant `reader` **on every domain, inherited to all its projects**
     (`PUT /v3/OS-INHERIT/domains/{d}/users/{u}/roles/{r}/inherited_to_projects`);
   - write the new password into the parent store: Keystone first, then the store. If the store
     write fails, the stored password is the old one, the next attempt gets 401 and bootstraps
     again, so it heals itself;
   - probe the call matrix below with the new reader.

   **Credential mode `admin-bootstrap`** for that collection, which then runs with the reader.
3. If none of this works, **credential mode `failed`**, with the reason (below).

A Keystone that is unreachable or answers 5xx is **never** a reason to read the admin credential;
only a 401 is (unit test `TestKeystoneOutageNeverReadsAdmin`).

**Rotation.** It is scheduled (`reader.rotationPeriod`; `0s` turns it off) and also happens on
demand whenever the credential is refused. Each rotation reruns the whole bootstrap, so it also
grants `reader` on domains created since the last one.

That is the reader's one coverage gap: **a domain created after the last bootstrap is not covered
until the next one**, and its projects are invisible to the reader until then (unit test
`TestBootstrapCoversEveryDomainAtThatTime`). The reader cannot list domains itself
(`identity:list_domains` is admin-only), so the collector cannot detect a new domain without the
admin credential.

`/status` shows, per installation:
- `credential` (`reader` | `admin-bootstrap` | `failed`);
- `bootstrapCause` and `lastBootstrap`;
- `readerRotatedAt`;
- the probed `readerCalls`;
- `overprivileged`: calls the reader can make that the default policies keep admin-only, meaning
  someone granted it more. It is reported and never used to widen anything.

The metrics are `cmp_usage_collector_credential_mode{mode}`,
`cmp_usage_collector_admin_credential_reads_total{cause}` (zero in steady state),
`cmp_usage_collector_reader_bootstraps_total{cause}` and
`cmp_usage_collector_reader_call_allowed{call}`.

### The reader's call matrix

The scope is OpenStack **2025.1**, the release the blueprint deploys
(`blueprints/nova/chart/values.yaml:2191`, `quay.io/airshipit/nova:2025.1-ubuntu_jammy`).
OpenStack-Helm ships `policy: {}` (`nova/chart/values.yaml:438`, `neutron/chart/values.yaml:381`),
so the upstream defaults apply, with oslo.policy `enforce_scope` and `enforce_new_defaults`
defaulting to `True` (`oslo_policy/opts.py:27-45` at stable/2025.1).

The policies below were read at `stable/2025.1` of each project. The **minimum scope** is the
`reader` role inherited to every project of every domain: no system scope, no domain scope, no
admin. Each project is read with a token scoped to that project, so a collection costs one token
per project.

| Call (what the collector does with it) | Policy, default rule | `reader` |
|---|---|---|
| `POST /v3/auth/tokens`, unscoped and project-scoped | – | ✅ |
| `GET /v3/auth/projects` (project list) | `identity:get_auth_projects`: `''`, any user (keystone `policies/auth.py:28-29`) | ✅, with inherited roles |
| `GET /v3/projects` (not used) | `identity:list_projects`: admin_required or system/domain reader (keystone `policies/project.py:64-65,170-172`) | ❌ 403 |
| `GET /limits` own project: instances, vCPU, RAM | `os_compute_api:limits`: `@` (nova `policies/limits.py:39-40`) | ✅ |
| `GET /limits?tenant_id=<other>` (not used) | `os_compute_api:limits:other_project`: `context_is_admin` = `role:admin` (`limits.py:51-52`, `base.py:40,73-75`) | ❌ 403 |
| `GET /os-quota-sets/<own>?usage=True`: storage | `volume_extension:quotas:show`: `xena_system_admin_or_project_reader` (cinder `policies/quotas.py:32-33`, `base.py:138-139,164-167`) | ✅ |
| `GET /os-quota-sets/<other>?usage=True` (not used) | same rule, other project | ❌ 403 |
| `GET /v2.0/floatingips?project_id=<own>` | `get_floatingip`: `ADMIN_OR_PROJECT_READER` (neutron `conf/policies/floatingip.py:92-93`, `base.py:37,49-50`) | ✅, own project only |
| `GET /servers/detail` own project (only with `collection.resourceRecords`) | `os_compute_api:servers:detail`: `PROJECT_READER_OR_ADMIN` (nova `policies/servers.py`) | ✅ |
| `GET /volumes/detail`, `GET /snapshots/detail` own project (same) | `volume:get_all`, `volume:get_all_snapshots`: `SYSTEM_READER_OR_PROJECT_READER` (cinder `policies/volumes.py`, `snapshots.py`) | ✅ |
| `GET /os-hypervisors/statistics`: **vcpu/ram capacity** | `os_compute_api:os-hypervisors:statistics`: `context_is_admin` (nova `policies/hypervisors.py:63-64`) | ❌ **403** |
| `GET /scheduler-stats/get_pools`: **storage capacity** | `scheduler_extension:scheduler_stats:get_pools`: `admin_api` (cinder `policies/scheduler_stats.py:25-26`, `base.py:156-158`) | ❌ **403** |

**Capacity needs more than `reader`, and the collector does not widen.** The two capacity calls
are admin-only. With the reader they answer 403. The collector reports them as `forbidden`
(`/status` `forbidden`, `cmp_usage_collector_reader_forbidden_total{call}`) and writes **no**
capacity rows. The window still counts as complete, because every usage metric was read.
Capacity rows are priced 0, so no cost changes; see "Open decisions".

**Proven:** against a fake Keystone/Nova/Cinder/Neutron that enforces exactly these rules
(`internal/openstack/openstacktest`, unit test `TestProbeMatrix`, and the kind proof, which
prints the matrix as the collector probed it). **Not proven:** the same calls against a real
OpenStack 2025.1 deployed by the blueprint. The table is read from upstream source, not observed.

### RBAC in the parent

`helm/cmp-usage-collector/templates/rbac.yaml`; kind step 9 checks it with `kubectl auth can-i`.

| ClusterRole | Rules | Bound | Why cluster-wide |
|---|---|---|---|
| `<release>-discovery` | `namespaces`, `services`: `get, list, watch`. With `integrity.enabled`: `pods`, `persistentvolumeclaims`: `get, list`; `metrics.k8s.io` `pods`: `get, list` | ClusterRoleBinding | Tenant namespaces appear at login. All read-only, no Secret. |
| (none) | A child's kubeconfig `vc-<vcluster>`: `get`, **by name**, in that child's host namespace only | a Role and RoleBinding **per child**, generated by Kyverno (`templates/kyverno-kubeconfig-grant.yaml`, `rbac.secretAccess: kyverno`, default) | Not cluster-wide: decided per tenant (2026-11-16). |
| Role `<release>-tag-keys` (only with a named list) | `configmaps`: `get`, **by name** | in that ConfigMap's namespace | The published tag keys. |
| Role `<release>-reader-store` | `secrets`: `get, create, update` | in `reader.store.namespace` only | The reader credentials (above) and the totals waiting to be sent. `create` cannot be named, so the namespace is the boundary. |
| Role `<release>-leader-election` | `leases` (all verbs), `events` create/patch | in its own namespace | Leader election: only the leader collects. |

**Does the parent ServiceAccount still need `get` on the vcluster kubeconfig? Only to bootstrap
or rotate.** The reader credential lives in the parent, so the routine path never reaches the
child API. The kubeconfig is still the only way in for the bootstrap (reading the admin openrc),
so the grant remains, scoped to one Secret per child.

**How the per-child grant is made (decided 2026-11-16: per tenant, generated by Kyverno; no
cluster-wide fallback).** A Kyverno `GeneratingPolicy` (`policies.kyverno.io/v1`), separate from every onboarding policy (it
never touches `tenant-namespace-on-login`), matches each child's `Vcluster` composition
(`composition.krateo.io/*/Vcluster`, any API version: the SelfserviceKrateo renders it in the
host namespace, named after the vcluster, krateo-selfservice-blueprint
`chart/templates/vcluster.yaml:521-525`) in namespaces labelled `krateo.io/tenant=true`, and
generates there:
- Role `<release>-kubeconfig-<vcluster>`: `get` on Secrets, `resourceNames: [vc-<vcluster>]`;
- RoleBinding of the same name to the collector's ServiceAccount.

`synchronize: true` keeps them with their child (removed with it), and `generateExisting: true`
covers children that predate the policy. The trigger is the composition, not the kubeconfig
Secret, so Kyverno never needs to list or watch Secrets.

**What Kyverno's background controller must hold.** Kubernetes lets a subject create a Role that
grants `get` on a Secret only if it holds that permission itself (or `escalate`, which would let
it grant anything). So with `rbac.kyverno.aggregateToBackgroundController: true` (default) the
chart aggregates into Kyverno's background-controller ClusterRole (label
`rbac.kyverno.io/aggregate-to-background-controller: "true"`): `get, list, watch` on the trigger
(`vclusters.composition.krateo.io`), full management of `roles` and `rolebindings`, and `get`
(not list, not watch) on `secrets`. That is Kyverno's ServiceAccount, never a tenant's. If the
platform's Kyverno values already grant these, set it to false.

**Not yet proven on a cluster:** the wildcard-version `kinds` match against the composition CRD
and the generate rules end to end. The kind proof installs no Kyverno: it creates the same
per-child Role and RoleBinding by hand (`hack/kind/e2e-kind.sh` step 4) and checks with
`kubectl auth can-i` that the collector can `get` `vc-alice` and no other Secret. The policy
itself is proven on the first cluster that runs Kyverno with this chart (the first GKE run).

**What the tenant can do to the reader.** The tenant administers its child and its Keystone, so it
can:
- read the reader's password. That gives it nothing it lacks: it is admin there;
- break the reader (change its password, delete the Secret). That costs one more bootstrap, which
  is counted;
- grant the reader more. That is reported as `overprivileged`;
- **remove the reader's role from some projects.** That makes those projects invisible, an
  under-report. The parent cannot prevent it; the integrity cross-check below is what can notice
  the effect.

## (c) Network path

| Hop | Allowed by |
|---|---|
| collector (krateo-system) → vcluster API Service and synced OpenStack Services in the tenant namespace | the tenant namespace's ingress policy admits `krateo-system`: assembly repository `01-tenant-namespace-on-login.yaml:383-420`; selfservice `chart/templates/networkpolicy.yaml:47-59` with `tenantIsolation.allowedNamespaces: [krateo-system]` (`chart/values.yaml:360-365`) |
| collector → ClickHouse HTTP (8123, krateo-system) | the health rows; same namespace. If the observability stack's optional `ops/ha/network-policies.yaml` is applied, its 8123 rule must also admit `app.kubernetes.io/name: cmp-usage-collector` |
| collector → showback | **not yet**: `assembly/showback/tenant-view/05-showback-ingress.yaml:28-45` admits only snowplow and the price-list loader. It needs a third peer: namespace `krateo-system`, pod label `app.kubernetes.io/name: cmp-usage-collector` (assembly repository change). |

So the collector **must run in `krateo-system`** (or a namespace added to every tenant's
`allowedNamespaces`).

The URLs come from the installation: the openrc's `OS_AUTH_URL` and the Keystone catalog
(OpenStack-Helm's internal endpoints, `http://<svc>.<ns>.svc.cluster.local:<port>/…`). Both are
written by whoever administers that OpenStack, which in a child is the tenant. So every URL goes
through the child's `Mapper` (`internal/discovery/discovery.go`) before any connection:

- accepted only if the host is `<svc>.<ns>[.svc[.cluster.local]]` **and** that child Service has
  a synced copy in **this child's** host namespace; the request goes to that copy
  (`<svc>-x-<ns>-x-<vc>.<host ns>.svc.cluster.local`, same port and path);
- refused: any other host (a parent Service, another tenant's Service, an IP, a public name), and
  a synced Service that has no pod selector or is `ExternalName`. With a selector, Kubernetes
  only routes to pods of the Service's own namespace, that is this tenant's own synced pods; a
  selector-less Service's endpoints are copied from the child and could point anywhere, an
  `ExternalName` is a DNS alias to anywhere;
- redirects are never followed by the usage collection; the health probe follows them only onto
  this child's own Services (see [Health](#health)); every response body is capped (8 MiB) and
  every request times out.

So a tenant cannot use the collector, or the admin token it holds, to reach anything but its own
child (unit tests `TestMapper`, `TestCollectRefusesForeignCatalogEndpoint`,
`TestCollectAuthURLRefused`). The catalog's `internal` interface is plain HTTP in
OpenStack-Helm's defaults; an `https` internal endpoint is verified against the system roots and
will fail unless its certificate chains to them.

## (d) Record ids and idempotency

- **Window**: `[floor(now / interval) · interval, + interval)`, UTC, exactly the emitter's
  (`contract-emitter.py:160-163`). `interval` must equal the chart's `serviceContract.usage.interval`
  (5m, `blueprints/openstack/chart/values.yaml:328-329`), because the price list prices one
  sample per window (assembly repository `assembly/showback/README.md:126-129`).
- **recordId** = showback's `deterministicID(org, tenant, blueprint, resourceId, metric,
  windowStart)`: sha256 over NUL-terminated parts, first 32 hex, window start as UTC RFC3339Nano
  (showback `internal/store/types.go:49-63`, the emitter `contract-emitter.py:63-72`). The
  collector sends it explicitly; unit test vectors were computed with the emitter's algorithm.
- The blueprint instance (`compositionId`) is **not** part of the id, although showback's own formula
  would add it: a window sent before the instance was known, or by an earlier release, is replaced and
  not counted next to the new one.
- `resourceId`: the Keystone project id for usage (as the emitter), or a resource's own id; for capacity
  `<vcluster>/<child namespace>/hypervisors|cinder-pools`, so two children (or two
  installations) of one tenant never overwrite each other's capacity row.
- showback stores usage in a `ReplacingMergeTree` keyed on all of those fields plus the id
  (`ddl/001_usage_records.sql`), rates insert by insert, and rebuilds its rollups from
  `showback_records FINAL` (showback `README.md`, "Rollups"). A record sent twice is one record.

So re-collecting a window (a retry, a restart, another replica) re-sends the same ids and changes
nothing; a later sample of the same window replaces the earlier one (last write wins, right for a
gauge). A **complete** window is not collected again by the same process. Kind step 6 restarts the
collector inside a window: raw rows for the window double, `FINAL` and the rated daily rollup count
it once. (The host meter and the child reader post pieces instead: see "Restarts and upgrades".)

**Measured but not taken**: when showback does not take a window, its totals are stored with the other
waiting parts (Secret `cuc-windows-<id>`) and sent later under the same record ids. If a request got no
clear answer, showback may hold its rows. With a record per resource the ids sent then are stored too,
and the next send writes 0 for each one it no longer carries: such a row would otherwise stand next to
a total that contains the resource.

**Windows filled afterwards**: a window that was not collected while it was current is counted as a gap
and filled once OpenStack answers again, as far as it can be proven ("Windows filled afterwards").

**Restarts and upgrades**: a window is written `grace` after it ends, so at any moment the running
process holds the window in progress. A rollout must therefore neither stop the sampling nor lose
what the old pod holds. The sandbox meter and the child reader do both of these:

1. **One sampler at a time.** Each takes a `coordination.k8s.io` Lease (chart value `lease`, a Role
   for that one Lease in the release namespace) before it samples. The Deployment rolls with
   `RollingUpdate` (`maxSurge: 1`, `maxUnavailable: 0`), never `Recreate`: the new pod starts
   beside the old one and waits as a standby; only the holder samples.
2. **Pieces, not windows.** On SIGTERM the holder stops sampling, closes its piece of every window
   it touched and posts them (bounded to 20s, `FlushTimeout`), and only then releases the Lease
   (`ReleaseOnCancel`), so the standby takes over within one retry period
   (`terminationGracePeriodSeconds: 60`). A piece is the span `[pieceStart, pieceEnd]` of one
   window that one holder covered; its quantity is the integral over that span divided by the whole
   window length, as for a whole window, so the pieces of a window add up to its value. A holder
   covers nothing before the instant it acquired the Lease (`Accumulator.NotBefore`), and the
   previous holder covered nothing after its last sample: the pieces of two holders are disjoint by
   construction.
3. **Record ids.** The id of a piece hashes the window, source, tenant, blueprint, resource, metric,
   composition and class and, only when the piece starts after its window does, the piece start. A
   window one holder covered from its start keeps exactly the id it always had (`RecordIDForPiece`
   equals `RecordIDFor` then), so steady-state data is unchanged; two holders' pieces never
   collide; re-posting a piece (a retry, a stop that is repeated) is idempotent. A piece that is
   not the whole window carries its span in the record fields `piece_start` (absent: it starts with its
   window) and `piece_end` (absent: it ends with it), never in tags, which are the customer's. showback sums
   the pieces of a window wherever it reads one (usage rows are distinct rows; the observed
   denominator has a `piece_start` of its own, showback migration 019).
4. **Showback floor.** Pieces need a showback that takes the piece fields. At start the sampler asks `GET /v1/capabilities`
   (`usagePieces`; showback 0.13.0 or later) and, on a definite no (404 or not announced), waits: the pod stays up, never becomes Ready (`/readyz` 503, `/healthz` still 200) and the rollout keeps the old pods,
   posting nothing and asking again with a bounded, jittered backoff until showback announces it (the same wait covers `usagePieceEpoch` with a Lease and
   `usageSamples` with samples on). The wait runs before the sampling Lease is asked for, so a waiting pod holds no Lease and never blocks the working holder.
   A showback that cannot be asked (down, a refusal, an unreadable token file) is retried for 30s, logged as an error and not waited for.
5. **Gaps stay explicit.** The seconds between the previous holder's last sample and the new holder's
   acquisition are unsampled and counted for nothing: never zero-filled, never extrapolated. The
   new holder logs `lease acquired` with the handover span (from the release to the acquisition),
   the old one logs the hand-over. A process that is killed instead of stopped (OOM, node loss)
   flushes nothing, and the Lease expires after `lease.duration`: its windows are a gap, as
   before.

A single process without a Lease (`lease.enabled: false`, or run by hand) samples as before; a
restart then posts its pieces and the next process posts its own, with distinct ids.

## Installations are asked independently

Every installation is collected on its own. A tick starts an attempt for each one that still has a
window to complete, waits for none of them and leaves alone those still being collected.

- **Bounded:** at most `collection.concurrency` are asked at once (default 8), and up to four times as
  many of those that do not answer.
- **A deadline each:** `collection.perChildTimeout` (90 s), and never more than a third of the window.
- **A first deadline that frees the slot.** After a tenth of that time (9 s) an installation that has
  not answered leaves its slot to the others. It goes on in a slow slot; when none is free it is stopped
  and asked again with the next tick. An installation that did not complete and took that long is asked
  in a slow slot from the start, until it answers (`slow` in `/status`). How long showback takes does
  not count, and neither does an attempt that is cut short because the collector stops.
- **So the others complete the same window,** also when many begin to hang in the same moment: they wait
  at most (hanging / `concurrency`) x the first deadline, once. With the defaults that is 27 s for 24
  hanging installations, and it stays below the window of 5 minutes up to about 260.
- **Slow ones share the slow slots.** More than four times `concurrency` of them can cost each other a
  window, never one of the others.
- **The samples and the health rows work the same way**, each with slots of its own
  (`samples.concurrency`, `health.concurrency`). A sample that is not read within its minute is left out
  (`samples_skipped_total{reason="late"}`). Health rows are written as soon as everybody has answered,
  and after 2 seconds for those who have; the others follow.
- **What a slot costs:** see [configuration.md](configuration.md#slots-and-memory).
- Installations of one tenant send one after the other, because they share `maxPerTenant`.
- What is asked of a child after its records were sent (the instance, Events) has slots of its own
  and at most 10 seconds; without a free slot it is asked in the next window.

## Windows filled afterwards

The totals are read "now", so a window in which OpenStack did not answer has no measurement. For each
project and service the last measurement is kept (Secret `cuc-windows-<id>`: ids and quantities). When
the service is measured again and windows lie in between, they are filled from what OpenStack still
knows, after the current window was sent. This holds over a restart and for the time in which the
collector itself was down. The figure of a window is the state at its start.

| Service | What is read | Recorded as |
|---|---|---|
| compute | the servers, those deleted since the gap began included, and the actions of those that changed | `complete` when every server is known for the whole gap **and** they add up to the totals measured before and after it; otherwise `minimum` |
| volumes, snapshots | those that exist: created before the window and unchanged since | `minimum` |
| floating IPs | those that exist: created before the window | `minimum` |

- **Marked**: every such record carries the tag `cmp.krateo.io/filled` with one of the two words.
- **A minimum can be too low, never too high.** Block storage and network do not show a project what it
  deleted. What was deleted, enlarged, resized or moved is left out of the windows before that.
- **Nothing is made up.** What cannot be proven gets no record: a project that is gone, windows older
  than `collection.fillMaxAge` (7 days). Lists that cannot be read are asked for again every window.
- **Nothing counts twice.** The record id is that of the window, so a late record takes the place of an
  earlier one. With a record per resource, the ids about to be sent are stored before the request; if
  its outcome is not known, the next one writes 0 for those it no longer carries.
- **No record means not measured.** A project has a record of its own per metric in every window that was
  measured or filled, zero included, with the tag `cmp.krateo.io/project-row: "true"`.
- **The end is said.** When OpenStack lists its projects and one is gone, or a service has left the
  catalogue, one last record per metric carries `cmp.krateo.io/ended: "true"` and a zero, in the first
  window without it. So a deleted project can be told from one that is not being measured. An outage
  never leads to it, and a later record without the tag means that the project is back. With
  `fillMaxAge: 0s` nothing is remembered, no end is said, and no record carries the two tags.
- **No gap before the first measurement**: a new installation, and the first window after an update to
  this version, are where counting begins.
- **The maximum of resources** holds per project and service here, not for the tenant as a whole: above it
  a window's figures stay on the project's row.
- **A server counts from its creation until it is deleted**, whatever its status, as in OpenStack's own
  totals.
- **Where a job archives or purges deleted servers, say so** (`collection.deletedServersKept`). Both
  (`nova-manage db archive_deleted_rows`, with or without `--purge`) take them out of Nova's list, and the
  totals before and after don't show a server that lived only inside the gap. This matters where
  deleted servers are removed sooner than a gap lasts: with the setting, a gap that reaches further back than
  they are kept is recorded as `minimum`. A job that takes all of them whatever their
  age keeps them for no certain time: set `1s`, and every filled window is a minimum. Empty means that no
  such job runs, which is the default of OpenStack-Helm.
- **Only the time in which nobody measured is filled.** What is kept is a beginning only if no other
  process or release measured after it; an earlier release leaves the Secret as it is. Whoever
  collects holds the Lease, and the Lease counts its holders (`leaseTransitions`). The number is
  kept with the measurement, and a new process uses the measurement only if it holds the Lease right
  after the one that wrote it. Otherwise it is forgotten, the log and a metric say so, and counting begins anew:
  windows that another release measured stay as they are, and windows nobody measured before that start
  stay without figures. So going back to an earlier release needs no step for this, by the chart or by
  the image alone. A collector that was only stopped for a time (no replica) fills that time.
  Limits: with `controller.leaderElection: false` nothing from before a start is filled. An earlier
  release that runs without leader election holds no Lease, so it is not noticed. And if a process ends
  after it took the Lease and before it wrote its number, the windows before it stay without figures.
- **Limits**: at most 20,000 records are sent per attempt; a long gap takes several windows.
- **Rights**: the same reader. The server list with `changes-since` and a server's actions are open to
  a project reader under the default policies (nova `policies/servers.py`, `instance_actions.py`).

## Tags, instance and single resources

**The instance.** Every record names the blueprint instance the installation belongs to: the one
object of `child.instanceResource` in the namespace its Keystone runs in. What a customer creates
inside that OpenStack, also through another blueprint (a volume, a network), is use of this
installation and carries its instance. The UID is kept as an annotation on the stored reader
credential.

With `collection.resourceRecords` off no record waits for the instance: the totals are sent at the
moment they always were, and only after every installation's records are sent is a child asked for
an instance that is not known yet. When it answers, the window's records are sent once more with the
instance. Their ids do not depend on it, so each replaces the one sent before; nothing counts twice.
When it does not, they stay without one and it is asked again in the next window. With the setting on
the totals wait instead (*Held parts*, below).

**Which tags.** A tag is text a tenant wrote. A key the platform or the collector writes itself is
never taken from one. With `collection.resourceRecords` off that is the only rule: a project's tags are
on its records as they always were. With it on, a tag is
sent only if its key has the service contract's form (letters, digits, `-`, `_`, 63 at most, no prefix;
a `.` is allowed too, since showback stores and queries it) and its value is at most 63 bytes of text
without control characters; a record carries at most 50. What is left out is left out whole and counted
by reason. Neither key nor value
is logged, exported or put in an Event.

Server and floating IP tags are split at the first `=`, project tags at `:` as before. **Metadata is
not a list of tags**: users and programs put anything in it, passwords included. Only keys the
operator names, or publishes in a ConfigMap, are read out of it. While a published list was never
readable, nobody can say which metadata is a tag, so servers and volumes count as unreadable. For one
key the order is metadata, the resource's tag, the project's tag. No name of a server, volume or user
is read or written; the project's name stays the tag it was (`cmp.krateo.io/openstack-project`).

**Single resources** (`collection.resourceRecords`). A project's use of one service is a *part*. Its
totals are measured as always. The part's resources are listed as well and get rows with their own
quantities; the project's row carries total minus list, 0 included, so that it replaces a whole total
sent earlier for the window. The sum is the measured total.

| Case | What happens |
|---|---|
| The list adds up to more than the total (a resource was created between the two reads) | the list counts, the project's row is 0, `list_exceeds_total_total` goes up |
| Only because of snapshots | the service does not count them (Cinder `no_snapshot_gb_quota`): they get no row |
| More resources than `maxPerTenant` leaves room for | the part stays one row on the project; reported |
| The list, or its tags, cannot be read; an entry has no id of its own; compute older than 2.47 | the part is held: total kept, nothing sent; other parts are sent |

**Held parts** (only with the setting on) are sent with the first window in which the tags can be read, with the tags of that
moment and only for resources that existed in the held window. If those add up to more than the kept
total, the total is sent whole. After 24 hours a part whose tags still cannot be read is sent whole
on the project's own record ids, with the project's tags and `cmp.krateo.io/resource-tags: not-read`,
so costs can show it as *not split*. That is final: the part is no longer held, and its window is not
split when the tags become readable. It is counted, in `/status` (`sentWhole`), in the log and an
Event, which names the tenant and the window. The same happens to a held part whose project is gone.
A part that waits only for the instance is sent split, without the instance. Held parts are kept per installation in the
Secret `cuc-windows-<id>`, at most 700 KiB packed; above that the oldest are
sent whole at once. If the Secret
cannot be written they stay in memory until the next attempt.

**A window sent per resource is not read again.** The Secret notes it, with the parts that could not
be measured yet. Without that, a restart in the middle of a window could find other resources than the
first reading and count both. This also covers switching the setting off. A release that does not know
the note is the reason for the order in [usage.md](usage.md#records-per-resource).

**Two processes.** Only the leader collects. Should two write the Secret, the second is refused by its
`resourceVersion`, keeps nothing and reads again; sending the same window twice changes nothing.

**Events** are written with the kubeconfig that is used already, about the instance found by its UID,
once per start, change and end of a condition (the last state is in the Secret). A child that does
not allow it is counted (`events_total{result="refused"}`) and not asked again for that condition.

## (e) Failure modes

Nothing that was not read is ever written. Each case is explicit and counted
(`cmp_usage_collector_*` metrics, labelled by tenant, namespace and vcluster), shown in `/status`
and logged:

| Case | What happens | Reason label |
|---|---|---|
| tenant namespace without `krateo.io/tenant-user` | skipped, counted | `namespaces_skipped_total{reason="no_tenant"}` |
| `vc-<vcluster>` missing or unusable | no records for that child | `kubeconfig_missing` |
| child API down, unreachable or refusing | no records | `child_unreachable` |
| stored reader credential missing, refused (401) or due for rotation | bootstrap: read the kubeconfig and the admin openrc, then collect with the reader (credential `admin-bootstrap`) | `admin_credential_reads_total{cause}`, `kubeconfig_reads_total{cause}` |
| bootstrap needed but the admin openrc is missing or incomplete | no records, credential `failed` | `credential_missing` |
| the admin openrc is refused, or a bootstrap step fails (no `reader` role, no permission) | no records, credential `failed` | `openstack_auth`, `reader_bootstrap_failed` |
| the new reader password cannot be stored in the parent, or the store cannot be read | no records this attempt; never a reason to read the kubeconfig or the admin openrc; after a failed write the next attempt gets 401 and bootstraps again | `reader_store_failed` |
| Keystone unreachable or 5xx, or the project list fails | no records (nothing can be attributed); **the admin openrc is not read** | `openstack_unreachable` |
| a capacity call refused to the reader (403) | no capacity rows; the window is still complete | `reader_forbidden_total{call}` |
| one API fails (e.g. Cinder down), a field is missing or not a number, an endpoint is refused | the measured metrics are posted, the failed ones are **absent**, not 0; retried every tick in the window | `partial` |
| the waiting totals cannot be read from the parent | with `collection.resourceRecords`: no records this attempt; without: the records are sent, except in the first window of a process, where nobody can say whether the process before sent it resource by resource: retried every tick; counted in `window_store_errors_total` | `window_store_failed` |
| the instance cannot be read | without `collection.resourceRecords`: the records are sent without it; with it: totals held, sent with the next window that knows it, after 24 hours without it | `instance{state="unknown"}` |
| tags cannot be read (only with `collection.resourceRecords`) | that part is held, the others are sent | `held_parts` |
| showback unreachable or 5xx | retried every tick in the window (same ids); the measured totals are stored meanwhile and sent with the first window showback takes again | `showback_unreachable`, `held_parts` |
| showback refuses (4xx) | counted, the reason logged with showback's message. 400, 413 and 422 say that the records are wrong: they are not kept. Any other refusal (401, 403, 429) is treated like an unreachable showback | `showback_refused` |
| a window ends incomplete | counted once per window and child: `missed` (nothing posted) or `partial`; filled later as far as it can be proven | `window_gaps_total{kind}`, `windows_open`, `windows_filled_total{how}` |

The emitter is different here on purpose: it turns a missing field into 0
(`contract-emitter.py:205-207`, `ab.get(..., 0)`) and a failed call into a WARN line with no rows.
The collector never turns an absence into a number. Two other differences, neither changing a
cost: `floating_ips.count` is written for every project when Neutron answered (0 included; the
emitter writes only projects holding one, `:218-219`), and capacity rows carry the tenant
(below), when the credential can read them at all.

## Integrity cross-check

The parent bills the right tenant, but **how much** a child reports comes from an OpenStack the
tenant administers. This check compares it with what the **host cluster** sees the child use, which
the tenant cannot alter. It runs once per window for each installation, right after a successful
collection (`internal/integrity`).

**Host-side signals** (the child's host namespace, objects labelled
`vcluster.loft.sh/managed-by=<vcluster>`):

| Signal | Source | Tenant-alterable? |
|---|---|---|
| compute pods | synced pods matching `integrity.computeSelectors` (default `application=nova,component=compute` or `application=libvirt`: OpenStack-Helm's nova-compute and libvirt), Running | the tenant chooses what runs, but not the pods' host-side existence or labels it set |
| compute CPU (cores) and memory (MiB) **used** | `metrics.k8s.io` PodMetrics (metrics-server reading the kubelets) of those pods | **no**: measured by the host |
| compute CPU/memory **requested** | the pods' spec; used only when no measurement exists (`hostSignals.source: requests`) | **yes**: a lower bound at best, never evidence against the tenant |
| backing storage (GiB) | capacity of Bound PVCs matching `integrity.storageSelector` | the size is requested by the tenant, the bound capacity is the host's |

**Checks.** "Implausible" means a window crossing one of these explicit thresholds, all chart
values:

| Check | Implausible when | Defaults (`integrity.*`) |
|---|---|---|
| `instances_zero_compute_busy` | OpenStack reports **0** instances while the compute pods use **≥ busyCores** | `busyCores: 1.0` |
| `vcpu_underreported` | host CPU **>** `vcpu.used × cpuRatio + cpuSlackCores` | `cpuRatio: 1.5`, `cpuSlackCores: 1.0` |
| `ram_underreported` | host memory **>** `ram.used × memRatio + memSlackMiB` | `memRatio: 1.5`, `memSlackMiB: 2048` |
| `storage_exceeds_backing` | `storage.used` **>** backing PVC capacity × (1 + `storageTolerance`) | `storageTolerance: 0.1`; off until `storageSelector` is set |

The thresholds are generous on purpose. A VM never burns more than its vCPUs, but nova-compute,
libvirt and qemu add overhead, hence the 1.5× ratio plus a whole core. Memory gets the same ratio
plus 2 GiB for agents and caches. The ratio rules can only catch **under**-reporting: the host
using more than the report can explain.

A check is `no_signal`, never `ok`, when nothing can discriminate:
- no compute pod matched;
- the metric was not reported this window;
- no storage selector is set, or no backing PVC matched.

A `no_signal` window neither grows nor resets a streak.

**Flagged** means implausible for `integrity.consecutiveWindows` windows in a row (default 3,
i.e. 15 minutes at 5m windows). A flagged check:
- sets `cmp_usage_collector_integrity_flagged{check}` = 1, and clears it on the first plausible
  window;
- shows in `/status` `integrity` (state, host, reported, limit, streak) and `hostSignals`;
- logs one line per window whose message starts `cmp.integrity.flagged check=<check> tenant="…"`.

The platform **Alert** (`templates/alert.yaml`, alert-provider `observability.krateo.io/v1alpha1`
in `krateo-system`) counts those lines:
- `where`: `ServiceName = '<alert.serviceName>' AND Body LIKE '%cmp.integrity.flagged check=%'`;
- `thresholdType: above` (alert-provider compares `>=`), `threshold: 6` per `interval: 1h`.

At 5m windows a persisting flag logs 12 lines an hour, so 6 means it stayed flagged at least half
the hour, on top of its own 15-minute debounce. The schema and the template refuse a threshold
below 1: "above 0" would fire on every evaluation.

**A flag is never a billing change.** The records are posted exactly as reported; the flag is for
a platform admin to look at (unit test `TestIntegrityFlagsUnderReportingAfterConsecutiveWindows`,
kind step 7).

**What discriminates and what is unproven:**

| Signal / check | On kind | Unproven |
|---|---|---|
| measured compute CPU and memory (metrics-server), `instances_zero_compute_busy`, `vcpu_underreported`, `ram_underreported` | **proven**: bob's nova-compute pod burned ~1 core and held ~700 MiB while his OpenStack reported 0, and all three flagged. Alice's idle pod with an honest report did not. | Whether a real OpenStack-Helm compute node accounts its VMs to the **pod**. libvirt can place qemu in the host's `machine.slice` instead of the container cgroup. If it does, metrics-server sees only the agents, and these checks can only catch the gross case (no VMs at all while nova-compute is busy). This must be measured on a real compute node before the thresholds are trusted. |
| requests fallback | unit-tested only | discriminates nothing against a hostile tenant, since it writes the requests itself |
| `storage_exceeds_backing` | `no_signal` (no selector configured), as designed | which PVCs back Cinder depends on the backend (LVM on a PVC, Ceph OSDs…). PVC capacity bounds the total; it cannot show that used storage was under-reported. Only the over-claim is checkable. |
| the Alert | admitted by the alert-provider 0.2.56 CRD (its CEL rules) | firing in HyperDX: no alert-provider controller or log pipeline on kind, and the `ServiceName` the platform gives these log rows is assumed to be `cmp-usage-collector` |
| child placement | | a baseline-PSS child cannot run privileged libvirt at all (selfservice `vcluster.yaml:404-421`), so real compute exists only for trusted-tenant placements |

## Health

**Decision (taken): the collector is the CMP's single emitter of the service contract, usage
and health.** The OpenStack blueprint carries no CMP logic, so its contract emitter (CronJobs
`openstack-emit-health`, every 1m, and `openstack-emit-usage`, every 5m:
`blueprints/openstack/chart/templates/contract-emitter.yaml`, `files/contract-emitter.py`) stays
off in the children. The collector already reaches each child's OpenStack from the parent with
the read-only reader, and knows the tenant; it now also writes the HEALTH rows.

The semantics are the emitter's, read at krateo-openstack-blueprint main `584d9ff` and at the
tag the catalog pins, `0.3.21` (`dea1d0e`): the two `contract-emitter.py` files are identical.
Line numbers below are of that file. `internal/health` is the implementation.

### What is reproduced exactly

| | The emitter | The collector |
|---|---|---|
| table | `cmp.health_records` (`CH_HEALTH_DATABASE` / `CH_HEALTH_TABLE`): `record_id, org, tenant, blueprint, component, status, reason, checked_at` | the same columns, JSONEachRow over the HTTP interface (`health.Record`) |
| bootstrap | `CREATE DATABASE IF NOT EXISTS`, then the `CREATE TABLE IF NOT EXISTS … ReplacingMergeTree(checked_at) … ORDER BY (org, tenant, blueprint, component, record_id)` DDL, on every run (`:355-376`, `bootstrapHealthTable: true`) | the same DDL verbatim (`health.TableDDL`), once per process and again whenever an insert finds the table missing; `CREATE DATABASE` only when ClickHouse answers that the database does not exist (see the grants below) |
| interval | `serviceContract.health.interval: 1m` | `health.interval: 1m` |
| components | every catalog service with an endpoint of `OS_INTERFACE` (first such endpoint), named by its `type` (else `name`, else `unknown`) (`:280-300`) | the same, from the catalog of a reader token |
| fallback | no catalog service had such an endpoint: the auth URL is probed as `identity` (`:301-304`) | the same |
| probe | an unauthenticated `GET` of the endpoint URL as advertised (an unsubstituted `%(tenant_id)s` is sent as is), timeout 5s per operation, redirects followed (urllib: 301/302/303/307/308, at most 10) (`:247-260`) | the same (`health.Prober`), through the child's Mapper (below) |
| `_service` | the worst component, `OK` < `Warning` < `Unknown` < `Critical` (`RANK`, `:244`), reason `worst of components` (`:305`) | the same |
| `record_id` | `deterministic_id(org, "", blueprint, component, window start RFC3339)` (the emitter's `service`): sha256 over NUL-terminated parts, first 32 hex (`:274`) | the same function, with the CMP tenant in place of `""` |
| `checked_at` | `%Y-%m-%d %H:%M:%S` UTC of the run's start, one value for all its rows (`:267`) | the evaluation's start, one value for all rows of a write |

The golden test `internal/health/golden_test.go` runs on `testdata/upstream_golden.json`, which
`hack/health-golden/gen.py` produced by running the emitter's own `collect_health`, unmodified,
with only its HTTP call and its clock stubbed. For every case (each outcome below, all healthy,
Warning only, the fallback) the collector's rows equal the emitter's field by field with tenant
`""`, and with the CMP tenant only `tenant` and the `record_id` it enters change.

### The criterion, per endpoint

The emitter has one criterion for every endpoint, and it is not "2xx": what counts is that the
service *answers*. Below 400, and 401 and 403 (a refusal of the missing token), are `OK`; 5xx is
`Critical`; any other 4xx is `Warning` (`:255-260`, `health.Classify`). Without an HTTP answer: a
timeout once connected is `Unknown` "timeout"; a connection that cannot be made (refused,
unresolvable, connect timeout, TLS) is `Critical` "URLError", the exception urllib wraps it in; a
server that closes without answering is `Critical` "RemoteDisconnected"; a reset while waiting is
`Critical` "ConnectionResetError" (`health.ClassifyError`; the mapping was checked against urllib
on Python 3.14 for each case). So each OpenStack-Helm endpoint is healthy on its own normal answer:

| Component (catalog type) | Endpoint probed (OpenStack-Helm internal) | Healthy answer | Status |
|---|---|---|---|
| `identity` | `http://keystone-api.<ns>.svc.cluster.local:5000/v3` | 200 (version document) | OK "http 200" (observed live) |
| `image` | `http://glance-api.<ns>.svc.cluster.local:9292` | **300 Multiple Choices** (version list) | OK "http 300" (observed live; a 2xx-only rule would call a healthy Glance down) |
| `compute` | `http://nova-api.<ns>.svc.cluster.local:8774/v2.1/%(tenant_id)s` | 401 (no token) | OK "http 401" |
| `placement` | `http://placement-api.<ns>.svc.cluster.local:8778` | 200 | OK "http 200" |
| `network` | `http://neutron-server.<ns>.svc.cluster.local:9696` | 200 | OK "http 200" |
| `volumev3` | `http://cinder-api.<ns>.svc.cluster.local:8776/v3/%(tenant_id)s` | 401 | OK "http 401" |
| `orchestration` | `http://heat-api.<ns>.svc.cluster.local:8004/v1/%(tenant_id)s` | 401 | OK "http 401" |
| any | – | 5xx / other 4xx / timeout / no connection | Critical / Warning / Unknown / Critical |

Horizon is not a catalog service, so neither the emitter nor the collector probes it (it serves
on port 80, not 8080, should a probe ever be added). Probes carry no credential (unit test
`TestProberSendsNoCredential`).

### What the CMP adds

- **The tenant.** Rows carry the CMP tenant the parent knows (the host namespace's
  `krateo.io/tenant-user`, as usage), never `""` and never anything read inside the child; `org`
  is `record.org`; `blueprint` is `record.blueprint` (the emitter called the column `service`).
- **Expected components.** The emitter reports what the catalog lists, so a service that is
  deployed but missing from the catalog simply has no row and drops out of `_service`. The
  collector also has an explicit expected set (`health.expectedComponents`): catalog type(s) →
  the child Service that marks the component installed (`image: glance-api`, …, `"volumev3|block-storage":
  cinder-api`). A component is expected for an installation when its marker Service exists in
  the installation's namespace, as the parent sees it (synced by vcluster); a marker `""` is
  always expected. An expected component the catalog lacks (no endpoint of the interface) is a
  **`Critical`** row, "expected (child Service glance-api exists) but absent from the catalog":
  a deployed service clients cannot find is down for them. It never drops out of the aggregate.
  Catalog components that are not expected keep their rows, as in the emitter.
- **A catalog that cannot be read is not silence.** Where the emitter's Job fails and writes
  nothing (Keystone down, credential refused), the collector still writes the window: `identity`
  probed at the reader's auth URL (the emitter's own fallback) and every other expected component
  `Unknown`, "catalog unavailable: <why>". When the child itself is unreachable, or the reader has
  not been bootstrapped yet, every expected component is `Unknown` with the reason.
- **Several installations per tenant.** The table has one row per tenant and component and
  window, so two installations of one tenant (two children, or two OpenStacks in one child) would
  overwrite each other. Per component the worst installation wins and its reason is prefixed with
  `<vcluster>/<namespace>: `; with a single installation the rows are exactly the emitter's. Two
  catalog entries of one type are merged the same way (the emitter writes both rows under one
  `record_id` and the table keeps either).

### Credentials and calls

Health uses the **reader** only. Per installation and window: the reader Secret is read from the
child (never the admin openrc; health never bootstraps or rotates the reader, which is the usage
loop's job), then an unscoped token, `GET /v3/auth/projects`, and a token scoped to the first
project (by id), whose catalog is used. The probes themselves are unauthenticated. No health
call needs admin.

Every advertised URL, and every redirect target, goes through the child's Mapper (section (c)):
an endpoint on anything but this child's own Services is `Unknown` "not probed: …", where the
emitter would have connected to it; a redirect off the child is not followed and is `Unknown`
too.

### ClickHouse: its own user, and failure is loud

The collector writes with its **own** ClickHouse user, from a Secret
(`health.clickhouse.existingSecret`, keys `username`/`password`), required by the chart while
health is on; the binary refuses to start with no user or with `default`. Users are declared on
the platform's ClickHouse through the installer (installer#603: `extraUsersConfig.users`,
`password_sha256_hex` only, grants per table, never per database: `INSERT ON default.*` would
include `default.krateo_audit`). The user needs exactly:

```sql
GRANT INSERT, CREATE TABLE ON cmp.health_records
```

(`CREATE TABLE` only while `bootstrapTable` is on; `CREATE DATABASE` only if the health database
does not exist). Kind proves these grants suffice for the bootstrap and the inserts on 26.8.

**ClickHouse absent or refusing is a failure, never a skip** (the decision behind the emitter's
Job going `Failed`). A window whose insert fails is not written; the collector

- counts it: `cmp_usage_collector_health_writes_total{result="failed",reason}` with reason
  `clickhouse_unreachable` (no answer), `clickhouse_refused` (an answer that is not success:
  authentication, grants, schema) or `clickhouse_bootstrap` (the table could not be created);
- shows it: `/status` `health.lastResult: failed`, `lastReason`, `lastError`, `written: false`;
- logs it as an error with the fixed marker `cmp.health.write_failed reason=… window=… rows=…`,
  which the platform Alert `<release>-health-writes` counts (5 in 15m by default);
- retries it every `health.tick` within the window (same `record_id`s: a late success replaces
  nothing twice), and counts a window that ends unwritten in
  `cmp_usage_collector_health_window_gaps_total`.

The usage collection is independent of it: a ClickHouse outage does not stop usage reaching
showback, and a showback outage does not stop health. The pod stays Ready: failing readiness
would remove it from its Service and hide `/status` and `/metrics`, the very signals.

### Differences from the emitter, all of them

| | The emitter | The collector | Why |
|---|---|---|---|
| tenant | `""` | the CMP tenant | the contract's per-tenant health |
| catalog credential | the admin openrc, project-scoped to `admin` | the reader, scoped to its first project | least privilege; the catalog is the same |
| expected but absent component | no row | `Critical` row | an absent service must count in `_service` |
| catalog unreadable | Job fails, no rows | `identity` probed, the rest `Unknown` rows | health must reflect an outage, not go stale |
| several installations of a tenant | n/a (one emitter per installation, tenant `""`) | worst per component, reason prefixed | one row per tenant and component |
| two catalog entries of one type | two rows, one `record_id`, the table keeps either | the worse one | deterministic |
| endpoint or redirect off the child | connected to | `Unknown` "not probed: …" | the Mapper (section (c)) |
| redirect to `ftp://` | followed by urllib (and usually fails, `URLError`) | `Unknown` "not probed" | no FTP client |
| other Python exceptions | the exception's class name | `URLError` (connection), `timeout`, `RemoteDisconnected`, `ConnectionResetError` | the four urllib cases a GET produces; anything else is reported as `URLError` |
| bootstrap | every run; the `CREATE TABLE` is pinned to `CH_DATABASE` (`showback`), so it fails on a cluster without showback's database even though the table is fully qualified | once per process (again if the table goes missing), not pinned; `CREATE DATABASE` only when needed | grants scoped to the one table |
| ClickHouse credential | optional (`existingSecret: ""` writes as `default`) | required, never `default` | its own user |
| timing | a CronJob per minute | a loop: every `health.tick` until the window is written | retries inside the window |

## Decided

Decided 2026-11-16, each asked directly:

- **Capacity under the reader: accept** (as implemented). With the reader no capacity rows are
  written; they are priced 0, so no cost changes. If capacity quantities are needed later, take
  them host-side, never by reading the admin openrc each window.
- **Kubeconfig grant scope: per tenant, generated by Kyverno**, with no cluster-wide fallback
  ("RBAC in the parent" above). `rbac.secretAccess` is `kyverno` (default) or `none`.
- **Reader rotation: daily.** `reader.rotationPeriod` defaults to `24h`, so a domain created after
  the last bootstrap is covered within a day (was 30 days).
- **Reader credential stored in the parent** ("Where the reader credential lives" above), so the
  child kubeconfig is read only at bootstrap and rotation.

## Open decisions

1. **Integrity thresholds and the VM-accounting question.** The defaults are a starting point.
   Before they are trusted, measure on a real compute node whether VM CPU and memory show up in
   the nova-compute/libvirt pods' metrics. If they don't, only the gross check is meaningful.
   Also decide who receives the Alert.
2. **Assembly-repository changes this needs**, in a draft change there (not merged):
   - admit the collector in `assembly/showback/tenant-view/05-showback-ingress.yaml`;
   - in `assembly/showback/config/usage-sources.yaml`, move OpenStack to the API path, the CMP
     tenant and `recordSource: cmp-usage-collector`;
   - the capacity metrics in the price list see no rows under the reader (`capacity: none`).
   That change vendors this chart by commit; it must be re-vendored from main after this change merges
   (the Kyverno grant and the reader store change the chart's templates and values).
3. **The emitter must stay off in children.** Its usage rows carry `tenant = <project name>`, so
   both would count; its health rows carry tenant `""` next to the collector's per-tenant rows.
   Nothing here detects it. The blueprint should drop the emitter (no CMP logic in it): the
   OpenStack blueprint's owner reports it is removing it, with a guard that fails a leftover
   `contractEmitter` value (2026-11-16, not yet released).
4. **Who reads `health_records`.** No consumer of the table was found in the platform repositories
   read for this change; whoever builds the per-tenant health view should read `_service` (and
   the components) per `tenant` with `FINAL`, latest `checked_at`.
