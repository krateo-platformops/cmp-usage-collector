---
type: Example
title: cmp-usage-collector — a CMP parent
description: Install the collector in the parent's krateo-system next to showback, with the values a CMP parent uses.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [example, helm, showback]
timestamp: 2026-11-01T00:00:00Z
---

# A CMP parent

```sh
helm install cmp-usage-collector oci://ghcr.io/krateo-platformops/charts/cmp-usage-collector \
  --version <x.y.z> -n krateo-system -f examples/platform/values.yaml
```

[values.yaml](values.yaml) sets the showback URL, the org, the usage window and the Secret holding
the collector's own ClickHouse user for the health rows (create it first, docs/configuration.md).
Then:

```sh
kubectl -n krateo-system get --raw \
  /api/v1/namespaces/krateo-system/services/cmp-usage-collector:8080/proxy/status | jq
```

shows, per tenant child installation, the last result (`success`, `partial`, `failed`), the
reason and the number of incomplete windows, and under `health` the last health window: whether
it was written, the failure reason if not, and each tenant's components and `_service` status.
