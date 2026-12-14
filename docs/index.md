---
type: Component
title: cmp-usage-collector — index
description: The map of the cmp-usage-collector doc bundle: the CMP's parent-side collector of tenant children's OpenStack usage into showback.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [component, showback, openstack, vcluster]
timestamp: 2026-11-01T00:00:00Z
---

# cmp-usage-collector

The CMP's parent-side usage collector: it reads each tenant child's OpenStack usage from the
parent cluster and writes it to showback, stamped with the tenant the parent knows, and writes the
service contract's health rows to ClickHouse.

| Doc | What it covers |
|---|---|
| [overview.md](overview.md) | How it works: discovery, collection loop, the boundary it keeps |
| [design.md](design.md) | The design with evidence: discovery, credential, network path, idempotency, failure modes, open decisions |
| [usage.md](usage.md) | Prerequisites, install, what to change around it, how to watch it |
| [configuration.md](configuration.md) | Every chart value and the environment it maps to |
| [child-reader.md](child-reader.md) | The child reader: the status.childAccess contract it consumes, compute rows, the resource ledger and MeterDefinitions, observed totals, heartbeats |
| [host-meter.md](host-meter.md) | The sandbox meter: sandbox run namespaces on the host, attributed by approved chart digest |
| [api.md](api.md) | What it reads, what it writes (UsageRecord), `/metrics`, `/status` |
| [examples.md](examples.md) | The runnable examples |
| [release.md](release.md) | How a tag ships the image and the chart |
| [log.md](log.md) | History and decisions |

Repository layout: `main.go` (manager wiring), `internal/discovery` (tenants, children, URL
mapping), `internal/child` (the child kubeconfig and openrc), `internal/openstack` (the
measurements), `internal/showback` (UsageRecord, recordId, client), `internal/health` (the
emitter's health semantics, the prober, the ClickHouse writer), `internal/collector` (the window
loop, the health loop, metrics, status), `cmd/host-meter` (the child reader and the sandbox meter), `internal/childreader` (the child reader),
`internal/sandbox`, `internal/blueprintindex` (the blueprint records), `helm/cmp-usage-collector`,
`hack/kind` (the kind proofs).
