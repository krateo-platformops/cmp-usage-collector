# cmp-usage-collector

The CMP's parent-side usage collector. Each tenant runs OpenStack in its own child Krateo (a
vcluster); this controller, running in the **parent**, reads every child's OpenStack usage and
writes it to the [showback](https://github.com/krateo-platformops/showback) engine
(`POST /v1/usage`), stamped with the tenant the parent knows. The tenant cannot reach the
reporting path.

## What is this

- **Discovery from the parent only**: tenant namespaces (`krateo.io/tenant=true`), the tenant id
  from `krateo.io/tenant-user`, children from vcluster's synced Services, OpenStack installations
  from a synced `keystone-api`.
- **Collection** once per usage window (5m), with the metric semantics of the OpenStack
  blueprint's contract emitter: `instances.count`, `vcpu.used`, `ram.used`, `storage.used`,
  `floating_ips.count` per Keystone project, and `vcpu/ram/storage.capacity` per installation.
- **Idempotent**: showback's deterministic `recordId`, so re-collecting a window never doubles.
- **Never zero-fills**: an unreachable child, a missing credential or a failed API writes nothing
  for what it covers and is counted (`/metrics`), reported (`/status`) and logged.
- **Read-only**: it collects with a dedicated Keystone user holding only the `reader` role, which
  it bootstraps once per installation with the admin openrc and rotates; the admin credential is
  not read in steady state.
- **Cross-checked**: reported usage is compared with what the host measures the child's compute
  pods using; implausible ratios are flagged (metrics, `/status`, a platform Alert), never billed
  differently.
- **Blueprint instance**: every record names the `Openstack` object it belongs to (`composition_id`).
  Otherwise the records are as in 0.14.x, sent at the same moment, without the platform's reserved
  tag keys. Optional, off by default: one record per server, volume, snapshot and floating IP with
  its own tags (`collection.resourceRecords`, [docs/usage.md](docs/usage.md#records-per-resource)).
- **Tags of an order**: optional, off by default (`childReader.orderTags`): the labels of an order inside a
  customer's platform go on its costs, for the keys of one list. Compute has a new tag from the next window
  on; for external resources the whole hour gets the last tags of that hour. Not covered: the costs of the AI
  gateway, manual charges, usage that belongs to no order, the base costs of a customer's platform, and
  orders placed on this cluster outside a customer's platform, which the child reader does not see
  ([docs/child-reader.md](docs/child-reader.md#tags-of-an-order-childreaderordertagsenabled-off-by-default)).
- **Health**: the service contract's health rows, as the OpenStack blueprint's emitter wrote them
  (each catalog component's unauthenticated answer mapped onto OK/Warning/Critical/Unknown, plus
  `_service`, the worst), now with the CMP tenant and expected components; written to ClickHouse
  with the collector's own user, and a failed write is a failure, never skipped.
- **Confined**: every URL an installation advertises is mapped onto that child's own synced
  Services or refused.

Why and how, with evidence: [docs/design.md](docs/design.md).

## Install

Into `krateo-system` (the namespace tenant namespaces admit), next to showback:

```sh
helm install cmp-usage-collector oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector \
  --version <x.y.z> -n krateo-system \
  --set showback.url=http://showback.krateo-system.svc:8080
```

showback authenticates writes with a ServiceAccount token: its `auth.writers` must list
`system:serviceaccount:<release-namespace>:<serviceAccount.name>` with `sources: [cmp-usage-collector]`
(see docs/configuration.md). showback's ingress NetworkPolicy, where it is on, must admit each
program of this release by its two labels (see [docs/usage.md](docs/usage.md), "Around it").

## Configure

Every value, with its reason, is in [helm/cmp-usage-collector/values.yaml](helm/cmp-usage-collector/values.yaml)
(validated by `values.schema.json`); the reference is [docs/configuration.md](docs/configuration.md).
The required values are `showback.url` and, while health is on, `health.clickhouse.existingSecret`.

## Examples

- [examples/platform](examples/platform/README.md): the values for a CMP parent.

## Docs

[docs/index.md](docs/index.md) is the map of the bundle; [docs/llms.txt](docs/llms.txt) indexes it
for agents.

## Develop & release

```sh
make test       # unit tests: fake OpenStack, fake showback, fake child API
make chart      # helm lint + render
make e2e-kind   # the kind proof: real vcluster 0.36, showback 0.1.3, ClickHouse 26.8
```

A bare-semver tag (`x.y.z`) publishes the image (`release-image.yaml`) and the chart
(`release-tag.yaml`), both stamped from the tag. Nothing is built or pushed by hand:
[docs/release.md](docs/release.md).
