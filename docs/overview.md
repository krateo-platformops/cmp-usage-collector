---
type: Architecture
title: cmp-usage-collector — overview
description: How the collector works: parent-only discovery of tenant children, one collection per usage window, the health rows, the URL boundary, and what it never writes.
resource: https://github.com/krateo-platformops/cmp-usage-collector
tags: [architecture, showback, vcluster, openstack]
timestamp: 2026-11-01T00:00:00Z
---

# Overview

```
parent cluster
 ├─ krateo-system
 │   ├─ cmp-usage-collector ──POST /v1/usage──▶ showback ──▶ ClickHouse
 │   │        └──────INSERT health_records (own user)──────────▶ ClickHouse
 │   │        │
 │   │        │ 1. tenant namespaces (krateo.io/tenant=true) → tenant = krateo.io/tenant-user
 │   │        │ 2. synced Services (vcluster.loft.sh/managed-by) → children; keystone-api → installs
 │   │        ▼
 └─ <tenant namespace>  (the child's host namespace)
     ├─ vcluster API Service  ◀── 3. vc-<vcluster> kubeconfig → child API → openrc Secret
     └─ <svc>-x-<ns>-x-<vc>   ◀── 4. Keystone / Nova / Cinder / Neutron, catalog URLs mapped here
```

Every tick (30s) the collector computes the current window (`floor(now / 5m)`), discovers the
children, and for each OpenStack installation that has not completed the window yet:

1. reads its **reader** credential from the parent (`reader.store.namespace`, in memory, per
   collection), without opening the child. On first contact, or when the reader is missing,
   refused or due for rotation (daily), it opens the child through its vcluster kubeconfig, reads
   the admin openrc **once** and uses it to create or reset a dedicated Keystone user holding only
   the `reader` role, which it stores in the parent;
2. with the reader, takes one project-scoped token per project and reads Nova limits, Cinder quota
   usage and Neutron floating IPs. The admin-only capacity calls answer 403 and are reported, not
   escalated;
3. stamps every sample with org, the **parent's** tenant, blueprint, window and showback's
   deterministic recordId, and posts them in one batch;
4. cross-checks the reported usage against what the host cluster measures the child's compute
   pods using, and flags implausible ratios (metrics, `/status`, a platform Alert). A flag never
   changes a bill.

**Health**, on its own loop: every minute, per installation, the reader's catalog is read and
each component's endpoint is probed unauthenticated, exactly as the OpenStack blueprint's contract
emitter did (status from the HTTP answer: OK, Warning, Critical, Unknown), plus a `_service` row,
the worst of them; an expected component missing from the catalog is Critical. The rows carry the
parent's tenant and go to ClickHouse `cmp.health_records` with the collector's own ClickHouse
user. A write that fails is a failure (metric, `/status`, error log, Alert), never skipped.

A complete window is not collected again; an incomplete one is retried every tick until the
window ends, then counted as a gap. A restarted or second collector re-sends the same ids, which
showback deduplicates.

**The boundary.** The tenant administers its child and its OpenStack, so everything read from the
child is untrusted. The tenant id never comes from there; and every URL the installation
advertises (auth URL, catalog) is rewritten onto this child's own synced Services with a pod
selector, or refused. Redirects are not followed, bodies are capped, requests time out.

**What it never writes**: a number that was not measured. A failed API, a missing field, an
unreachable child or a missing credential produce no record for what they cover. See
[design.md](design.md) for the evidence and the open decisions.
